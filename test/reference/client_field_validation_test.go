package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const validationReply = `{"apiVersion":"lab.example/v1","kind":"Greeting","metadata":{"name":"x","namespace":"dev","uid":"uid-1","resourceVersion":"3"}}`
const validationResources = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"lab.example/v1","resources":[
    {"name":"greetings","kind":"Greeting","namespaced":true,"verbs":["get","create","update","patch","delete"]},
    {"name":"greetings/status","kind":"Greeting","namespaced":true,"verbs":["update","patch"]},
    {"name":"greetings/approval","kind":"Greeting","namespaced":true,"verbs":["get","create","update","patch"]}
]}`

// Inspect the resulting query at a loopback server. A raw ApplyPatchType
// patch inherits the default, whereas the dedicated Apply methods do not.
func checkValidationWire(t *testing.T, run func(context.Context, string) error) {
	t.Helper()
	const root = "/apis/lab.example/v1"
	const collection = root + "/namespaces/dev/greetings"
	const named = collection + "/x"
	const status = named + "/status"
	const approval = named + "/approval"
	const managed = "fieldManager=demo"
	const strict = "fieldValidation=Strict"
	const warn = "fieldValidation=Warn"
	const ignore = "fieldValidation=Ignore"
	type call struct{ method, path, query, patchType string }
	const merge = "application/merge-patch+json"
	const apply = "application/apply-patch+yaml"
	expected := []call{
		{"GET", named, "", ""},
		{"POST", collection, strict, ""},
		{"PUT", named, strict, ""},
		{"PATCH", named, strict, merge},
		{"PATCH", named, warn, merge},
		{"PATCH", named, managed + "&" + strict, apply},
		{"PATCH", named, managed, apply},
		{"PUT", status, strict, ""},
		{"PATCH", status, strict, merge},
		{"PATCH", status, warn, merge},
		{"PATCH", status, managed + "&" + strict, apply},
		{"PATCH", status, managed, apply},
		{"GET", approval, "", ""},
		{"POST", approval, strict, ""},
		{"PUT", approval, ignore, ""},
		{"PATCH", approval, strict, merge},
		{"PATCH", named, ignore, merge},
		{"PATCH", named, warn, merge},
		{"PATCH", named, strict, merge},
		{"DELETE", named, "", ""},
		{"PATCH", named, "", merge},
	}
	var mu sync.Mutex
	var got []call
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == "GET" && r.URL.RequestURI() == root {
			_, _ = w.Write([]byte(validationResources))
			return
		}
		var media string
		if r.Method == "PATCH" {
			media = r.Header.Get("Content-Type")
		}
		mu.Lock()
		got = append(got, call{r.Method, r.URL.Path, r.URL.Query().Encode(), media})
		mu.Unlock()
		_, _ = w.Write([]byte(validationReply))
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if err := run(ctx, server.URL); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(got, expected) {
		for i, c := range got {
			if i >= len(expected) {
				t.Errorf("unexpected request %d: %+v", i, c)
			} else if c != expected[i] {
				t.Errorf("request %d got %+v, want %+v", i, c, expected[i])
			}
		}
		t.Fatalf("field-validation defaults differed across %d requests (expected %d)", len(got), len(expected))
	}
}

func TestScopedFieldValidationReference(t *testing.T) {
	checkValidationWire(t, func(ctx context.Context, host string) error {
		api, err := newAPIClient(strings.TrimPrefix(host, "http://127.0.0.1:"), "", "")
		if err != nil {
			return err
		}
		defer api.http.CloseIdleConnections()
		api.discovered = &discoveryCache{}
		base := &OperatorClient{api: api}
		scoped, err := base.WithFieldValidation("Strict")
		if err != nil {
			return err
		}
		nested, err := scoped.WithFieldValidation("Ignore")
		if err != nil {
			return err
		}
		resource := Resource{"lab.example/v1", "Greeting", "dev"}
		obj, err := scoped.Get(ctx, resource, "x")
		if err != nil {
			return err
		}
		call := func(c *OperatorClient, verb, sub, validation string) error {
			op := operationFor(obj, verb)
			op.subresource, op.fieldValidation = sub, validation
			var body any
			if verb == "create" && sub == "" {
				op.name = ""
			}
			if verb == "apply" {
				op.fieldManager = "demo"
			}
			if op.hasBody() {
				body = json.RawMessage(validationReply)
			}
			if verb == "patch" {
				body = json.RawMessage("{}")
			}
			_, err := c.Execute(ctx, op, body)
			return err
		}
		dedicated := func(status bool) error {
			opts := ApplyOptions{FieldManager: "demo"}
			if status {
				_, err := scoped.ApplyStatus(ctx, obj, map[string]any{}, opts)
				return err
			}
			_, err := scoped.ApplyObject(ctx, resource, "x", map[string]any{}, opts)
			return err
		}
		return errors.Join(
			call(scoped, "create", "", ""),
			call(scoped, "update", "", ""),
			call(scoped, "patch", "", ""),
			call(scoped, "patch", "", "Warn"),
			call(scoped, "apply", "", ""),
			dedicated(false),
			call(scoped, "update", "status", ""),
			call(scoped, "patch", "status", ""),
			call(scoped, "patch", "status", "Warn"),
			call(scoped, "apply", "status", ""),
			dedicated(true),
			call(scoped, "get", "approval", ""),
			call(scoped, "create", "approval", ""),
			call(scoped, "update", "approval", "Ignore"),
			call(scoped, "patch", "approval", ""),
			call(nested, "patch", "", ""),
			call(nested, "patch", "", "Warn"),
			call(scoped, "patch", "", ""),
			call(scoped, "delete", "", ""),
			call(base, "patch", "", ""),
		)
	})
}

func TestScopedFieldValidationRejectsInvalidDefaults(t *testing.T) {
	c := &OperatorClient{}
	for _, bad := range []string{"strict", "Warning", " Strict", "Warn\n", "Ignore,Warn"} {
		if _, err := c.WithFieldValidation(bad); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
	scoped, err := c.WithFieldValidation("Warn")
	if err != nil {
		t.Fatal(err)
	}
	nested, err := scoped.WithFieldValidation("")
	if err != nil || nested.fieldValidation != "Warn" || c.fieldValidation != "" {
		t.Fatal("default leaked or reset")
	}
}

func TestScopedFieldValidationUpstream(t *testing.T) {
	checkValidationWire(t, func(ctx context.Context, host string) error {
		gv := schema.GroupVersion{Group: "lab.example", Version: "v1"}
		mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{gv})
		mapper.Add(gv.WithKind("Greeting"), meta.RESTScopeNamespace)
		obj := func() *unstructured.Unstructured {
			x := &unstructured.Unstructured{}
			x.SetGroupVersionKind(gv.WithKind("Greeting"))
			x.SetName("x")
			x.SetNamespace("dev")
			return x
		}
		cfg := &rest.Config{Host: host, QPS: -1}
		clientOpts := client.Options{Mapper: mapper, HTTPClient: http.DefaultClient}
		base, err := client.New(cfg, clientOpts)
		if err != nil {
			return err
		}
		clientOpts.FieldValidation = "Strict"
		scoped, err := client.New(cfg, clientOpts)
		if err != nil {
			return err
		}
		nested := client.WithFieldValidation(scoped, client.FieldValidation("Ignore"))
		patch := client.RawPatch(types.MergePatchType, []byte("{}"))
		apply := client.RawPatch(types.ApplyPatchType, []byte(validationReply))
		owner := client.FieldOwner("demo")
		warn, ignore := client.FieldValidation("Warn"), client.FieldValidation("Ignore")
		return errors.Join(
			scoped.Get(ctx, client.ObjectKeyFromObject(obj()), obj()),
			scoped.Create(ctx, obj()),
			scoped.Update(ctx, obj()),
			scoped.Patch(ctx, obj(), patch),
			scoped.Patch(ctx, obj(), patch, warn),
			scoped.Patch(ctx, obj(), apply, owner),
			scoped.Apply(ctx, client.ApplyConfigurationFromUnstructured(obj()), owner),
			scoped.Status().Update(ctx, obj()),
			scoped.Status().Patch(ctx, obj(), patch),
			scoped.Status().Patch(ctx, obj(), patch, warn),
			scoped.Status().Patch(ctx, obj(), apply, owner),
			scoped.Status().Apply(ctx, client.ApplyConfigurationFromUnstructured(obj()), owner),
			scoped.SubResource("approval").Get(ctx, obj(), obj()),
			scoped.SubResource("approval").Create(ctx, obj(), obj()),
			scoped.SubResource("approval").Update(ctx, obj(), ignore),
			scoped.SubResource("approval").Patch(ctx, obj(), patch),
			nested.Patch(ctx, obj(), patch),
			nested.Patch(ctx, obj(), patch, warn),
			scoped.Patch(ctx, obj(), patch),
			scoped.Delete(ctx, obj()),
			base.Patch(ctx, obj(), patch),
		)
	})
}
