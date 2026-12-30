package main

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestChildFieldsBeforeIO(t *testing.T) {
	c := &OperatorClient{}
	target := Resource{"v1", "ConfigMap", "dev"}
	for _, raw := range []string{
		`bad`, `{} {}`, `null`, `[]`, `{"metadata":"wrong"}`, `{"metadata":{"ownerReferences":[]}}`, `{"metadata":{"namespace":"dev"}}`,
		`{"metadata":{"labels":{"a":1}}}`, `{"metadata":{"annotations":null}}`, `{"meta\u0064ata":{"uid":"steal"}}`,
		`{"apiVersion":"v1"}`, `{"ki\u006ed":"Secret"}`, `{"status":{}}`, `{"Metadata":{}}`, `{"spec":{"data":null}}`,
		`{"spec":{"items":[{"x":0,"\u0078":1}]}}`, `{"data":{},"\u0064ata":{}}`,
	} {
		if _, err := c.EnsureControlled(t.Context(), patchObservation(), target, "data", json.RawMessage(raw)); err == nil {
			t.Errorf("accepted %q", raw)
		}
	}
	for _, change := range []func(*Object){
		func(o *Object) { o.UID = "" }, func(o *Object) { o.Name = "" }, func(o *Object) { o.Kind = "" }, func(o *Object) { o.APIVersion = "" }, func(o *Object) { o.ResourceVersion = "" },
		func(o *Object) { o.Namespace = "other" }, func(o *Object) { o.DeletionTimestamp = &metav1.Time{} },
	} {
		root := patchObservation()
		change(root)
		if _, err := c.EnsureControlled(t.Context(), root, target, "data", map[string]string{}); err == nil {
			t.Errorf("accepted invalid parent %#v", root)
		}
	}
	if _, err := c.EnsureControlled(t.Context(), patchObservation(), target, "../evil", map[string]string{}); err == nil {
		t.Fatal("invalid key")
	}
	if _, err := c.EnsureControlled(t.Context(), patchObservation(), Resource{"v1", "Node", ""}, "node", map[string]string{}); err == nil {
		t.Fatal("namespaced parent with cluster dependent")
	}
}

func TestMissingChildStatus(t *testing.T) {
	for _, raw := range []string{"", "not found", `{"code":404}`, `{"kind":"Status","status":"Failure","reason":"NotFound"}`} {
		if !validMissingResponse([]byte(raw)) {
			t.Errorf("rejected 404 %q", raw)
		}
	}
	for _, raw := range []string{`{`, `[]`, `{"kind":"ConfigMap"}`, `{"code":"404"}`, `{"code":0}`,
		`{"code":403,"c\u006fde":404}`, `{"status":"Success"}`, `{"reason":null}`, `{"reason":"Forbidden"}`} {
		if validMissingResponse([]byte(raw)) {
			t.Errorf("accepted 404 %q", raw)
		}
	}
}

func TestChildFieldComparison(t *testing.T) {
	parse := func(s string) map[string]any {
		t.Helper()
		fields, err := childJSON([]byte(s))
		if err != nil {
			t.Fatal(err)
		}
		return fields
	}
	want := parse(`{"spec":{"n":900719925474099312345,"items":[{"a":1.23,"b":null},0],"template":{"name":"x"}}}`)
	live := `{"spec":{"n":900719925474099312345.000,"items":[{"b":null,"a":123e-2},-0.00],"template":{"name":"x","other":42},"keep":true}}`
	if !childMatches(want, parse(live), false) {
		t.Fatal("map subset and numerically equal array should converge")
	}
	for _, diff := range []string{
		strings.Replace(live, "345.", "344.", 1), strings.Replace(live, `"b":null`, `"other":null`, 1),
		strings.Replace(live, `"b":null`, `"b":null,"extra":true`, 1), strings.Replace(live, "-0.00]", "0,1]", 1),
		strings.Replace(live, "123e-2", "1.23000000000000000000001", 1),
	} {
		if childMatches(want, parse(diff), false) {
			t.Errorf("missed drift in %s", diff)
		}
	}
	if childNumber("1e10000000000000000000000000") != childNumber("10e9999999999999999999999999") {
		t.Fatal("large exponent comparison")
	}
}

func TestEnsureControlledCluster(t *testing.T) {
	root := patchObservation()
	root.Namespace = ""
	root.APIVersion = "lab.example/v1"
	root.Kind = "Root"
	target := Resource{Version: "lab.example/v1", Kind: "Child"}
	const desired = `{"metadata":{"labels":{"tier":"a"},"annotations":{"team":"blue"}},"spec":{"data":[1,null,{"keep":null}],"number":900719925474099312345}}`
	const live = `{"apiVersion":"lab.example/v1","kind":"Child","metadata":{"name":"item","uid":"child","resourceVersion":"4","ownerReferences":[{"apiVersion":"lab.example/v1","kind":"Root","name":"app","uid":"original","controller":true}]}}`
	for _, tc := range []struct {
		name       string
		get, write int
		outcome    ChildOutcome
	}{
		{"create", 404, 201, ChildCreated}, {"patch", 200, 200, ChildUpdated}, {"gone", 200, 404, ChildGone}, {"write-conflict", 200, 409, ""},
		{"contradictory-404", 404, 0, ""}, {"embedded-404", 200, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			c := subresourceClient(func(req *http.Request) (*http.Response, error) {
				calls++
				status, body := tc.get, live
				if tc.get == 404 {
					body = ""
				}
				if tc.name == "contradictory-404" {
					body = `{"kind":"Status","code":403,"reason":"NotFound"}`
				}
				if tc.name == "embedded-404" {
					body = `{"kind":"Status","status":"Failure","code":404,"reason":"NotFound"}`
				}
				if calls == 1 {
					if req.Method != "GET" || req.URL.Path != "/apis/lab.example/v1/children/item" {
						t.Fatalf("unexpected lookup %s %s", req.Method, req.URL)
					}
				} else {
					if calls != 2 || tc.write == 0 {
						t.Fatal("unsafe or repeated write")
					}
					raw, err := io.ReadAll(req.Body)
					if err != nil {
						t.Fatal(err)
					}
					values, err := childJSON(raw)
					if err != nil {
						t.Fatal(err)
					}
					fields, _ := childJSON([]byte(desired))
					if !childMatches(fields, values, false) {
						t.Fatalf("lost fields: %s", raw)
					}
					meta := values["metadata"].(map[string]any)
					if tc.get == 404 {
						if req.Method != "POST" || req.URL.Path != "/apis/lab.example/v1/children" || len(meta) != 4 || meta["namespace"] != nil || meta["name"] != "item" || meta["ownerReferences"] == nil || values["kind"] != "Child" || values["apiVersion"] != target.Version {
							t.Fatalf("unexpected create: %s", raw)
						}
					} else if req.Method != "PATCH" || req.URL.Path != "/apis/lab.example/v1/children/item" || len(meta) != 3 || meta["resourceVersion"] != "4" {
						t.Fatalf("unexpected patch: %s", raw)
					}
					status, body = tc.write, `{}`
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			c.api.discovered.put(&metav1.APIResourceList{GroupVersion: target.Version, APIResources: []metav1.APIResource{{Name: "children", Kind: target.Kind}}})
			outcome, err := c.EnsureControlled(t.Context(), root, target, "item", json.RawMessage(desired))
			if outcome != tc.outcome || (err != nil) != (outcome == "") || (tc.write == 409 && !apierrors.IsConflict(err)) || calls != 1 && tc.write == 0 || calls != 2 && tc.write != 0 {
				t.Fatalf("got %s, %v in %d calls", outcome, err, calls)
			}
		})
	}
}
