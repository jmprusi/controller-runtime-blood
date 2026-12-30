package conformance

import (
	"strings"
	"testing"
)

func TestClientSubresources(t *testing.T) {
	binary := clientBinary(t)
	const (
		deploy     = "apps/v1 Deployment --namespace=dev --name=web"
		scale      = deploy + " --subresource=scale"
		scalePath  = deploymentPath + "/web/scale"
		scaleBody  = `{"apiVersion":"autoscaling/v1","kind":"Scale","metadata":{"name":"web","namespace":"dev","resourceVersion":"23"},"spec":{"replicas":3}}`
		deployment = `{"name":"deployments","kind":"Deployment","namespaced":true,"verbs":["get","update","patch","create"]}`
		scaleSub   = `{"name":"deployments/scale","group":"autoscaling","version":"v1","kind":"Scale","namespaced":true,"verbs":["get","update","patch"]}`
		apps       = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"apps/v1","resources":[` + scaleSub + `,` + deployment + `,
			{"name":"replicasets/scale","kind":"Scale","namespaced":true,"verbs":["create"]},
			{"name":"deployments/revision","kind":"Revision","namespaced":true,"version":"v2","verbs":["update"]},
			{"name":"deployments/scaled-copy","kind":"Copy","group":"lab.example","namespaced":true,"verbs":["create"]}]}`
		evict        = "create v1 Pod --name=p --namespace=dev --subresource=eviction"
		evictionPath = "/api/v1/namespaces/dev/pods/p/eviction"
		evictionBody = `{"apiVersion":"policy/v1","kind":"Eviction","metadata":{"name":"p","namespace":"dev"},"deleteOptions":{"gracePeriodSeconds":0}}`
		core         = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[
			{"name":"pods","kind":"Pod","namespaced":true},
			{"name":"pods/eviction","kind":"Eviction","namespaced":true,"group":"policy","version":"v1","verbs":["create"]},
			{"name":"namespaces","kind":"Namespace","namespaced":false},
			{"name":"namespaces/finalize","kind":"Namespace","namespaced":false,"verbs":["update"]}]}`
		finalize = `{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"dev"},"spec":{"finalizers":[]}}`
		success  = `{"kind":"Status","apiVersion":"v1","status":"Success"}`
		jsonType = "application/json"
	)
	run := func(t *testing.T, tc clientCase) {
		t.Helper()
		path, resources := "/apis/apps/v1", apps
		if strings.Fields(tc.args)[1] == "v1" {
			path, resources = "/api/v1", core
		}
		runClientDiscovery(t, binary, tc, localClientEndpoint(t), path, resources)
	}
	// The body identifies the subresource kind. The URL and discovery GET
	// stay on the parent's version even for Scale and Eviction.
	for name, tc := range map[string]clientCase{
		"scale-get":        {"get " + scale, "", "GET", scalePath, "", 200, scaleBody, ""},
		"scale-update":     {"update " + scale, scaleBody, "PUT", scalePath, jsonType, 200, scaleBody, ""},
		"scale-merge":      {"patch " + scale, `{"spec":{"replicas":4}}`, "PATCH", scalePath, "application/merge-patch+json", 200, scaleBody, ""},
		"scale-json":       {"patch " + scale + " --patch-type=json", `[{"op":"replace","path":"/spec/replicas","value":3}]`, "PATCH", scalePath, "application/json-patch+json", 200, scaleBody, ""},
		"scale-apply":      {"apply " + scale + " --force --field-manager=writer", scaleBody, "PATCH", scalePath + "?fieldManager=writer&force=true", "application/apply-patch+yaml", 200, scaleBody, ""},
		"eviction":         {evict, evictionBody, "POST", evictionPath, jsonType, 201, success, ""},
		"eviction-denied":  {evict, `{}`, "POST", evictionPath, jsonType, 429, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"TooManyRequests","code":429}`, "429 TooManyRequests"},
		"cluster-finalize": {"update v1 Namespace --name=dev --subresource=finalize", finalize, "PUT", "/api/v1/namespaces/dev/finalize", jsonType, 200, finalize, ""},
		"implicit-group":   {"update " + deploy + " --subresource=revision", `{"apiVersion":"apps/v2","kind":"Revision"}`, "PUT", deploymentPath + "/web/revision", jsonType, 200, success, ""},
		"implicit-version": {"create " + deploy + " --subresource=scaled-copy", `{"apiVersion":"lab.example/v1","kind":"Copy"}`, "POST", deploymentPath + "/web/scaled-copy", jsonType, 201, success, ""},
	} {
		t.Run(name, func(t *testing.T) { run(t, tc) })
	}
	for name, tc := range map[string]clientCase{
		"wrong-kind":             {args: "update " + scale, input: `{"kind":"Deployment"}`},
		"wrong-group":            {args: "update " + scale, input: `{"apiVersion":"apps/v1","kind":"Scale"}`},
		"wrong-version":          {args: "update " + scale, input: `{"apiVersion":"autoscaling/v2"}`},
		"wrong-patch-kind":       {args: "patch " + scale, input: `{"kind":"Deployment"}`},
		"wrong-create-kind":      {args: evict, input: `{"apiVersion":"v1","kind":"Pod"}`},
		"wrong-create-name":      {args: evict, input: `{"metadata":{"name":"other"}}`},
		"wrong-create-namespace": {args: evict, input: `{"metadata":{"namespace":"other"}}`},
		"scale-create":           {args: "create " + scale, input: scaleBody},
		"eviction-get":           {args: "get v1 Pod --name=p --namespace=dev --subresource=eviction"},
		"eviction-patch":         {args: "patch v1 Pod --name=p --namespace=dev --subresource=eviction", input: "{}"},
		"missing":                {args: "get " + deploy + " --subresource=missing"},
		"wrong-scope":            {args: "get apps/v1 Deployment --name=web --subresource=scale"},
	} {
		t.Run("invalid-"+name, func(t *testing.T) { run(t, tc) })
	}
	for name, sub := range map[string]string{
		"ambiguous":    scaleSub + "," + scaleSub,
		"scope":        strings.Replace(scaleSub, `"namespaced":true`, `"namespaced":false`, 1),
		"no-verbs":     `{"name":"deployments/scale","kind":"Scale","namespaced":true}`,
		"empty-verbs":  `{"name":"deployments/scale","kind":"Scale","namespaced":true,"verbs":[]}`,
		"other-parent": strings.Replace(scaleSub, "deployments/scale", "other/scale", 1),
	} {
		t.Run("discovery-"+name, func(t *testing.T) {
			runClientDiscovery(t, binary, clientCase{args: "get " + scale}, localClientEndpoint(t), "/apis/apps/v1", strings.Replace(apps, scaleSub, sub, 1))
		})
	}
	// Empty discovery path makes any HTTP request a fixture failure.
	reject := func(t *testing.T, args string) {
		runClientDiscovery(t, binary, clientCase{args: args, input: "{}"}, localClientEndpoint(t), "", "")
	}
	for _, s := range []string{"exec", "attach", "portforward", "proxy", "log", "Scale", "a.b", "scale/status", "scale%2Fstatus", "scale?x", "1scale"} {
		t.Run("unsafe-"+s, func(t *testing.T) { reject(t, "get "+deploy+" --subresource="+s) })
	}
	for name, args := range map[string]string{
		"list":                "list apps/v1 Deployment --subresource=scale",
		"watch":               "watch apps/v1 Deployment --subresource=scale",
		"delete":              "delete " + scale,
		"missing-create-name": "create v1 Pod --namespace=dev --subresource=eviction",
		"duplicate":           "get " + scale + " --subresource=scale",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { reject(t, args) })
	}
}
