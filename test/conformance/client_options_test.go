package conformance

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestClientOptions(t *testing.T) {
	binary := clientBinary(t)
	const (
		item       = people + "/kai"
		named      = "lab.example/v1 Person --namespace=dev --name=kai"
		remove     = "delete " + named + " "
		patch      = "patch " + named + " --patch-type=json"
		jsonPatch  = "application/json-patch+json"
		options    = `{"apiVersion":"v1","kind":"DeleteOptions",`
		success    = `{"apiVersion":"v1","kind":"Status","status":"Success"}`
		conflict   = `{"apiVersion":"v1","kind":"Status","status":"Failure","code":409,"reason":"Conflict"}`
		operations = `[
			{"op":"test","path":"/metadata/resourceVersion","value":"73"},
			{"op":"add","path":"/spec/items/-","value":{"n":9007199254740993,"text":"é"}},
			{"path":"/spec/~0old~1key","value":null,"op":"replace","comment":"ignored"},
			{"op":"copy","from":"/spec/a~1b","path":"/spec/b"},
			{"op":"move","from":"/spec/b","path":"/spec/b2"},
			{"op":"remove","path":"/spec/items/0"}
		]`
	)
	for name, tc := range map[string]clientCase{
		"delete-all":          {remove + "--grace-period-seconds=0 --precondition-resource-version=rv+/= --precondition-uid=uid-1 --propagation-policy=Foreground", options + `"gracePeriodSeconds":0,"preconditions":{"uid":"uid-1","resourceVersion":"rv+/="},"propagationPolicy":"Foreground"}`, "DELETE", item, "application/json", 200, success, ""},
		"delete-uid-conflict": {remove + "--precondition-uid=stale", options + `"preconditions":{"uid":"stale"}}`, "DELETE", item, "application/json", 409, conflict, "409 Conflict"},
		"delete-version":      {remove + "--precondition-resource-version=a+b/9=", options + `"preconditions":{"resourceVersion":"a+b/9="}}`, "DELETE", item, "application/json", 200, success, ""},
		"delete-orphan":       {remove + "--propagation-policy=Orphan", options + `"propagationPolicy":"Orphan"}`, "DELETE", item, "application/json", 200, success, ""},
		"delete-background":   {remove + "--propagation-policy=Background --grace-period-seconds=42", options + `"propagationPolicy":"Background","gracePeriodSeconds":42}`, "DELETE", item, "application/json", 200, success, ""},
		"delete-max-grace":    {remove + "--grace-period-seconds=9223372036854775807", options + `"gracePeriodSeconds":9223372036854775807}`, "DELETE", item, "application/json", 200, success, ""},
		"explicit-merge":      {"patch " + named + " --patch-type=merge", `{"spec":{"stale":null}}`, "PATCH", item, "application/merge-patch+json", 200, stored, ""},
		"json-operations":     {patch, operations, "PATCH", item, jsonPatch, 200, stored, ""},
		"json-status":         {patch + " --field-manager=writer+/ --subresource=status", `[{"op":"add","path":"/status/ready","value":false}]`, "PATCH", item + "/status?fieldManager=writer%2B%2F", jsonPatch, 200, stored, ""},
		"json-empty":          {patch, "[]", "PATCH", item, jsonPatch, 200, stored, ""},
		"json-root":           {patch, `[{"op":"test","path":"","value":null},{"op":"copy","from":"","path":"/snapshot"}]`, "PATCH", item, jsonPatch, 200, stored, ""},
		"json-conflict":       {patch, `[{"op":"test","path":"/spec/a","value":1}]`, "PATCH", item, jsonPatch, 409, conflict, "409 Conflict"},
	} {
		t.Run(name, func(t *testing.T) { runClient(t, binary, tc) })
	}
	// Local CLI and JSON validation must happen before the discovery GET.
	reject := func(t *testing.T, args, input string) {
		t.Helper()
		runClientAt(t, binary, clientCase{args: args, input: input}, func(http.Handler) clientEndpoint {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				t.Errorf("unexpected API request %s %s", r.Method, r.URL)
				w.WriteHeader(400)
			}))
			t.Cleanup(s.Close)
			return clientEndpoint{address: strings.TrimPrefix(s.URL, "http://127.0.0.1:")}
		})
	}
	for name, flags := range map[string]string{
		"empty-uid":        "--precondition-uid=",
		"empty-version":    "--precondition-resource-version=",
		"uid-control":      "--precondition-uid=a\x7fb",
		"version-control":  "--precondition-resource-version=a\x01b",
		"policy":           "--propagation-policy=foreground",
		"negative-grace":   "--grace-period-seconds=-1",
		"signed-grace":     "--grace-period-seconds=+1",
		"fractional-grace": "--grace-period-seconds=1.5",
		"grace-overflow":   "--grace-period-seconds=9223372036854775808",
		"duplicate-uid":    "--precondition-uid=a --precondition-uid=b",
		"duplicate-grace":  "--grace-period-seconds=0 --grace-period-seconds=1",
		"patch-type":       "--patch-type=json",
	} {
		t.Run("invalid-delete-"+name, func(t *testing.T) { reject(t, remove+flags, "") })
	}
	for name, args := range map[string]string{
		"get-uid":        "get " + named + " --precondition-uid=x",
		"get-version":    "get " + named + " --precondition-resource-version=y",
		"get-policy":     "get " + named + " --propagation-policy=Background",
		"get-grace":      "get " + named + " --grace-period-seconds=0",
		"patch-type":     "patch " + named + " --patch-type=strategic-typo",
		"duplicate-type": patch + " --patch-type=merge",
		"apply-type":     "apply " + named + " --field-manager=x --patch-type=merge",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { reject(t, args, "{}") })
	}
	for name, body := range map[string]string{
		"object": "{}", "null": "null", "trailing": "[] []", "scalar-element": "[false]",
		"missing-op": `[{"path":"/a"}]`, "unknown": `[{"op":"merge","path":"/a"}]`,
		"missing-path": `[{"op":"remove"}]`, "null-path": `[{"op":"remove","path":null}]`,
		"relative-path":         `[{"op":"remove","path":"spec/a"}]`,
		"escape":                `[{"op":"remove","path":"/spec/a~2b"}]`,
		"truncated-escape":      `[{"op":"remove","path":"/~"}]`,
		"copy-no-from":          `[{"op":"copy","path":"/a"}]`,
		"move-null-from":        `[{"op":"move","from":null,"path":"/a"}]`,
		"bad-from":              `[{"op":"copy","from":"/a~3","path":"/b"}]`,
		"move-descendant":       `[{"op":"move","from":"/a","path":"/a/b"}]`,
		"duplicate-op":          `[{"op":"remove","op":"remove","path":"/a"}]`,
		"duplicate-path":        `[{"op":"remove","path":"/a","path":"/b"}]`,
		"duplicate-from":        `[{"op":"copy","from":"/a","from":"/b","path":"/c"}]`,
		"duplicate-value":       `[{"op":"add","path":"/a","value":null,"value":1}]`,
		"add-missing-value":     `[{"op":"add","path":"/a"}]`,
		"test-missing-value":    `[{"op":"test","path":"/a"}]`,
		"replace-missing-value": `[{"op":"remove","path":"/a"},{"op":"replace","path":"/b"}]`,
	} {
		t.Run("invalid-json-"+name, func(t *testing.T) { reject(t, patch, body) })
	}
	t.Run("merge-array", func(t *testing.T) { reject(t, "patch "+named+" --patch-type=merge", "[]") })
}
