package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const scaleAck = `{"apiVersion":"autoscaling/v1","kind":"Scale","metadata":{"name":"a","namespace":"dev","uid":"a7","resourceVersion":"10"},"spec":{"replicas":3},"status":{"replicas":1}}`

func subresourceWriter(r *CacheReader, trip mutationTransport) *OperatorClient {
	api := subresourceClient(trip)
	api.api.discovered.put(&metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
		{Name: "pods", Kind: "Pod", Namespaced: true},
		{Name: "pods/scale", Kind: "Scale", Group: "autoscaling", Version: "v1", Namespaced: true, Verbs: metav1.Verbs{"patch", "update"}},
		{Name: "pods/resize", Kind: "Pod", Namespaced: true, Verbs: metav1.Verbs{"patch", "update"}},
		{Name: "pods/other", Kind: "Scale", Group: "autoscaling", Version: "v1", Namespaced: true, Verbs: metav1.Verbs{"patch"}},
		{Name: "pods/eviction", Kind: "Eviction", Group: "policy", Version: "v1", Namespaced: true, Verbs: metav1.Verbs{"create"}},
	}})
	api.writes = r
	return api
}

func TestConsistentSubresourceWrites(t *testing.T) {
	for _, test := range []struct{ sub, verb, patch, body string }{
		{"scale", "update", "", scaleAck},
		{"scale", "apply", "", `{"spec":{"replicas":3}}`},
		{"scale", "patch", "", `{"metadata":{"uid":"a7"},"spec":{"replicas":3}}`},
		{"scale", "patch", "json", `[{"op":"replace","path":"/spec/replicas","value":3}]`},
		{"resize", "patch", "", `{"metadata":{"uid":"a7"}}`},
	} {
		t.Run(test.sub+"-"+test.verb+test.patch, func(t *testing.T) {
			item := readerObject("a", "7", "null")
			store, r := consistencyFixture(t, item)
			op := operationFor(item, test.verb)
			op.subresource, op.patchType = test.sub, test.patch
			if test.verb == "apply" {
				op.fieldManager = "fixture"
			}
			calls := 0
			api := subresourceWriter(r, func(req *http.Request) (*http.Response, error) {
				calls++
				if len(store.progress.active) != 1 || req.URL.Path != "/api/v1/namespaces/dev/pods/a/"+test.sub {
					t.Fatalf("missing parent barrier for %s", req.URL)
				}
				raw := scaleAck
				if test.sub == "resize" {
					raw = strings.NewReplacer("autoscaling/v1", "v1", "Scale", "Pod").Replace(raw)
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(raw))}, nil
			})
			if _, err := api.Execute(t.Context(), op, json.RawMessage(test.body)); err != nil {
				t.Fatal(err)
			}
			if calls != 1 || store.progress.pending["a"] != 10 {
				t.Fatal("request replayed or returned version missed")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
			defer cancel()
			if _, err := r.attempt(ctx).Get(readerResource, "a"); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected blocked parent read: %v", err)
			}
			if err := store.change(readerObject("b", "11", "null"), false); err != nil {
				t.Fatal(err)
			}
			if got, err := r.Get(readerResource, "a"); err != nil || got == nil {
				t.Fatalf("failed to unblock: %v", err)
			}
		})
	}
}

func TestConsistentSubresourceGuards(t *testing.T) {
	item := readerObject("a", "7", "null")
	store, r := consistencyFixture(t, item)
	reply := scaleAck
	code := 200
	calls := 0
	api := subresourceWriter(r, func(req *http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(reply))}, nil
	})
	op := operationFor(item, "patch")
	op.subresource = "scale"
	for _, bad := range []string{
		`{}`, strings.Replace(scaleAck, `"uid":"a7",`, "", 1), strings.Replace(scaleAck, "a7", "other", 1),
		strings.Replace(scaleAck, "Scale", "Pod", 1), strings.Replace(scaleAck, "autoscaling/v1", "v1", 1),
		strings.Replace(scaleAck, `"a"`, `"b"`, 1), strings.Replace(scaleAck, "dev", "other", 1),
		strings.Replace(scaleAck, `"10"`, `"opaque"`, 1), strings.Replace(scaleAck, `"uid":`, `"uid":"a7","uid":`, 1),
	} {
		reply = bad
		before := calls
		if _, err := api.Execute(t.Context(), op, json.RawMessage(scaleAck)); err == nil || calls != before+1 {
			t.Fatalf("unexpected result for %q: %v", bad, err)
		}
	}
	before := calls
	for _, uid := range []string{`null`, `""`, `7`, `"a7","uid":"a7"`} {
		if _, err := api.Execute(t.Context(), op, json.RawMessage(`{"metadata":{"uid":`+uid+`}}`)); err == nil || calls != before {
			t.Fatalf("sent invalid guard %s", uid)
		}
	}
	code = 409
	reply = `{"kind":"Status","apiVersion":"v1","code":409,"status":"Failure","reason":"Conflict"}`
	if _, err := api.Execute(t.Context(), op, json.RawMessage(scaleAck)); err == nil {
		t.Fatal("ignored HTTP error")
	}
	code = 200
	reply = `{}`
	if _, err := api.WithoutReadYourWrites().Execute(t.Context(), op, json.RawMessage(scaleAck)); err != nil {
		t.Fatal(err)
	}
	op.dryRun = true
	if _, err := api.Execute(t.Context(), op, json.RawMessage(scaleAck)); err != nil {
		t.Fatal(err)
	}
	op.dryRun = false
	op.subresource = "other"
	if _, err := api.Execute(t.Context(), op, json.RawMessage(scaleAck)); err != nil {
		t.Fatal(err)
	}
	op.verb, op.subresource = "create", "eviction"
	if _, err := api.Execute(t.Context(), op, json.RawMessage(`{"apiVersion":"policy/v1","kind":"Eviction"}`)); err != nil {
		t.Fatal(err)
	}
	if len(store.progress.active)+len(store.progress.pending) != 0 {
		t.Fatal("unobserved write or failed request left reader blocked")
	}
}
