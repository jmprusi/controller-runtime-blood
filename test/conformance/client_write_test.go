package conformance

import "testing"

func TestClientWriteOptions(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope      = "lab.example/v1 Person --namespace=dev"
		named      = scope + " --name=kai"
		item       = people + "/kai"
		collection = "delete-collection " + scope
		typ        = "application/json"
		strategic  = "application/strategic-merge-patch+json"
		options    = `{"apiVersion":"v1","kind":"DeleteOptions"`
		success    = `{"kind":"Status","apiVersion":"v1","status":"Success"}`
		denied     = `{"kind":"Status","apiVersion":"v1","status":"Failure","code":403,"reason":"Forbidden"}`
		replace    = `{"data":{"$patch":"replace","message":"hi"}}`
	)
	// Writes carry DryRun in the query, except DELETE, where Kubernetes
	// reads it from DeleteOptions. Selectors stay in the collection URL.
	for name, tc := range map[string]clientCase{
		"create":              {"create " + scope + " --field-validation=Strict --dry-run --field-manager=writer", person, "POST", people + "?dryRun=All&fieldValidation=Strict&fieldManager=writer", typ, 201, stored, ""},
		"update-status":       {"update " + named + " --subresource=status --dry-run --field-validation=Warn", stored, "PUT", item + "/status?dryRun=All&fieldValidation=Warn", typ, 200, stored, ""},
		"merge":               {"patch " + named + " --field-validation=Ignore", `{"spec":{"stale":null}}`, "PATCH", item + "?fieldValidation=Ignore", "application/merge-patch+json", 200, stored, ""},
		"json":                {"patch " + named + " --dry-run --patch-type=json --field-validation=Strict", `[{"op":"add","path":"/spec/message","value":"hello"}]`, "PATCH", item + "?fieldValidation=Strict&dryRun=All", "application/json-patch+json", 200, stored, ""},
		"strategic":           {"patch v1 ConfigMap --name=kai --namespace=dev --patch-type=strategic --dry-run --field-validation=Strict", replace, "PATCH", configsPath + "/kai?dryRun=All&fieldValidation=Strict", strategic, 200, `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"kai","namespace":"dev"},"data":{"message":"hi"}}`, ""},
		"apply":               {"apply " + named + " --dry-run --force --field-validation=Warn --field-manager=writer+v2", person, "PATCH", item + "?fieldManager=writer%2Bv2&dryRun=All&fieldValidation=Warn&force=true", "application/apply-patch+yaml", 200, stored, ""},
		"delete":              {"delete " + named + " --dry-run", options + `,"dryRun":["All"]}`, "DELETE", item, typ, 200, success, ""},
		"delete-guarded":      {"delete " + named + " --precondition-uid=uid --dry-run --grace-period-seconds=0", options + `,"dryRun":["All"],"gracePeriodSeconds":0,"preconditions":{"uid":"uid"}}`, "DELETE", item, typ, 200, success, ""},
		"collection":          {collection, options + "}", "DELETE", people, typ, 200, success, ""},
		"collection-filtered": {collection + " --label-selector=tier=blue,stage!=prod --field-selector=metadata.name=a+b --grace-period-seconds=0 --dry-run --propagation-policy=Foreground", options + `,"dryRun":["All"],"gracePeriodSeconds":0,"propagationPolicy":"Foreground"}`, "DELETE", people + "?labelSelector=tier=blue,stage!=prod&fieldSelector=metadata.name=a%2Bb", typ, 200, success, ""},
		"collection-cluster":  {"delete-collection v1 Namespace --label-selector=unused --propagation-policy=Background", options + `,"propagationPolicy":"Background"}`, "DELETE", "/api/v1/namespaces?labelSelector=unused", typ, 200, success, ""},
		"collection-denied":   {collection + " --dry-run", options + `,"dryRun":["All"]}`, "DELETE", people, typ, 403, denied, "403 Forbidden"},
	} {
		t.Run(name, func(t *testing.T) { runClient(t, binary, tc) })
	}
	for name, args := range map[string]string{
		"missing-namespace": "delete-collection lab.example/v1 Person",
		"cluster-namespace": "delete-collection v1 Namespace --namespace=dev",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { runClient(t, binary, clientCase{args: args}) })
	}
	// Reject bad flag combinations and malformed patch bodies before discovery.
	reject := func(t *testing.T, args, input string) {
		t.Helper()
		runClientDiscovery(t, binary, clientCase{args: args, input: input}, localClientEndpoint(t), "", "")
	}
	for name, flag := range map[string]string{
		"name": "--name=kai", "subresource": "--subresource=status", "limit": "--limit=10",
		"continue": "--continue=abc", "resource-version": "--resource-version=29",
		"uid": "--precondition-uid=uid", "precondition-rv": "--precondition-resource-version=23",
		"validation": "--field-validation=Warn", "manager": "--field-manager=writer", "force": "--force",
		"patch-type": "--patch-type=strategic", "grace": "--grace-period-seconds=-1", "propagation": "--propagation-policy=none",
	} {
		t.Run("invalid-collection-"+name, func(t *testing.T) { reject(t, collection+" "+flag, "") })
	}
	for name, args := range map[string]string{
		"get": "get " + named + " --dry-run", "watch": "watch " + scope + " --dry-run", "list": "list " + scope + " --field-validation=Warn",
		"delete": "delete " + named + " --field-validation=Strict", "delete-selector": "delete " + named + " --label-selector=x",
		"assigned": "create " + scope + " --dry-run=true", "duplicate": "delete " + named + " --dry-run --dry-run",
		"empty": "update " + named + " --field-validation=", "case": "patch " + named + " --field-validation=warn",
		"repeated":        "patch " + named + " --field-validation=Warn --field-validation=Strict",
		"strategic-apply": "apply " + named + " --field-manager=writer --patch-type=strategic",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { reject(t, args, "{}") })
	}
	for name, body := range map[string]string{"array": "[]", "null": "null", "wrong-name": `{"metadata":{"name":"other"}}`} {
		t.Run("invalid-strategic-"+name, func(t *testing.T) { reject(t, "patch "+named+" --patch-type=strategic", body) })
	}
}
