package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type staticMapReport struct {
	Listed         string `json:"listed"`
	Conflict       bool   `json:"conflict"`
	Revision       string `json:"revision"`
	State          string `json:"state"`
	Node           string `json:"node"`
	UnknownKind    bool   `json:"unknownKind"`
	UnknownVersion bool   `json:"unknownVersion"`
	UnknownGroup   bool   `json:"unknownGroup"`
}

// Build a fixed mapper from caller-supplied discovery data. The irregular
// plural is intentional. No live discovery client is available for misses.
func TestStaticMapperUpstream(t *testing.T) {
	checkStaticMapper(t, func(ctx context.Context, endpoint string, lists []metav1.APIResourceList) (staticMapReport, error) {
		var report staticMapReport
		mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{{Group: "lab.example", Version: "v1"}, corev1.SchemeGroupVersion})
		for _, list := range lists {
			gv, err := schema.ParseGroupVersion(list.GroupVersion)
			if err != nil {
				return report, err
			}
			for _, r := range list.APIResources {
				if strings.Contains(r.Name, "/") {
					continue
				}
				scope := meta.RESTScopeRoot
				if r.Namespaced {
					scope = meta.RESTScopeNamespace
				}
				mapper.AddSpecific(gv.WithKind(r.Kind), gv.WithResource(r.Name), gv.WithResource(r.SingularName), scope)
			}
		}
		c, err := client.New(&rest.Config{Host: endpoint}, client.Options{Mapper: mapper})
		if err != nil {
			return report, err
		}
		gv := schema.GroupVersion{Group: "lab.example", Version: "v1"}
		key := client.ObjectKey{Namespace: "dev", Name: "alice"}
		person := &unstructured.Unstructured{}
		person.SetGroupVersionKind(gv.WithKind("Person"))
		if err := c.Get(ctx, key, person); err != nil {
			return report, err
		}
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(gv.WithKind("PersonList"))
		if err := c.List(ctx, list, client.InNamespace(key.Namespace)); err != nil {
			return report, err
		}
		if len(list.Items) != 1 {
			return report, fmt.Errorf("expected one person, got %d", len(list.Items))
		}
		report.Listed = list.Items[0].GetName()
		patch := func() error {
			body := fmt.Sprintf(`{"metadata":{"resourceVersion":%q},"status":{"state":"ready"}}`, person.GetResourceVersion())
			return c.Status().Patch(ctx, person, client.RawPatch(types.MergePatchType, []byte(body)))
		}
		report.Conflict = apierrors.IsConflict(patch())
		if err := c.Get(ctx, key, person); err != nil {
			return report, err
		}
		if err := patch(); err != nil {
			return report, err
		}
		if err := c.Get(ctx, key, person); err != nil {
			return report, err
		}
		report.Revision = person.GetResourceVersion()
		report.State, _, err = unstructured.NestedString(person.Object, "status", "state")
		if err != nil {
			return report, err
		}
		miss := func(gvk schema.GroupVersionKind) bool {
			unknown := &unstructured.Unstructured{}
			unknown.SetGroupVersionKind(gvk)
			return meta.IsNoMatchError(c.Get(ctx, key, unknown))
		}
		report.UnknownKind = miss(gv.WithKind("PersonAlias"))
		report.UnknownVersion = miss(gv.WithKind("Person").GroupKind().WithVersion("v2"))
		report.UnknownGroup = miss(schema.GroupVersionKind{Group: "other.example", Version: "v1", Kind: "Person"})
		var node corev1.Node
		if err := c.Get(ctx, client.ObjectKey{Name: "worker"}, &node); err != nil {
			return report, err
		}
		report.Node = string(node.UID)
		return report, nil
	})
}

func checkStaticMapper(t *testing.T, run func(context.Context, string, []metav1.APIResourceList) (staticMapReport, error)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	typeMeta := metav1.TypeMeta{APIVersion: "v1", Kind: "APIResourceList"}
	lists := []metav1.APIResourceList{
		{TypeMeta: typeMeta, GroupVersion: "lab.example/v1", APIResources: []metav1.APIResource{
			{Name: "people", SingularName: "person", Namespaced: true, Kind: "Person", Verbs: metav1.Verbs{"get", "list"}},
			{Name: "people/status", Namespaced: true, Kind: "Person", Verbs: metav1.Verbs{"get", "patch"}},
		}},
		{TypeMeta: typeMeta, GroupVersion: "v1", APIResources: []metav1.APIResource{
			{Name: "nodes", SingularName: "node", Kind: "Node", Verbs: metav1.Verbs{"get"}},
		}},
	}
	const collection = "/apis/lab.example/v1/namespaces/dev/people"
	const one = collection + "/alice"
	person := func(rv, state string) string {
		return fmt.Sprintf(`{"apiVersion":"lab.example/v1","kind":"Person","metadata":{"name":"alice","namespace":"dev","uid":"uid-1","resourceVersion":%q},"status":{"state":%q}}`, rv, state)
	}
	script := []struct {
		method, target, rv string
		code               int
		reply              string
	}{
		{"GET", one, "", 200, person("1", "waiting")},
		{"GET", collection, "", 200, `{"apiVersion":"lab.example/v1","kind":"PersonList","metadata":{"resourceVersion":"1"},"items":[` + person("1", "waiting") + `]}`},
		{"PATCH", one + "/status", "1", 409, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Conflict","code":409}`},
		{"GET", one, "", 200, person("2", "waiting")},
		{"PATCH", one + "/status", "2", 200, person("3", "ready")},
		{"GET", one, "", 200, person("3", "ready")},
		{"GET", "/api/v1/nodes/worker", "", 200, `{"apiVersion":"v1","kind":"Node","metadata":{"name":"worker","uid":"node-uid","resourceVersion":"17"}}`},
	}
	var mu sync.Mutex
	position := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if position >= len(script) || r.Method != script[position].method || r.RequestURI != script[position].target {
			t.Errorf("unexpected request at step %d: %s %s", position, r.Method, r.RequestURI)
			w.WriteHeader(http.StatusForbidden)
			return
		}
		step := script[position]
		position++
		raw, err := io.ReadAll(io.LimitReader(r.Body, 4096))
		if err != nil || len(raw) >= 4096 {
			t.Error("unreadable request body")
		}
		if step.rv != "" {
			var patch map[string]any
			want := map[string]any{"metadata": map[string]any{"resourceVersion": step.rv}, "status": map[string]any{"state": "ready"}}
			if r.Header.Get("Content-Type") != string(types.MergePatchType) || json.Unmarshal(raw, &patch) != nil || !reflect.DeepEqual(patch, want) {
				t.Errorf("wrong status patch at revision %s", step.rv)
			}
		} else if len(bytes.TrimSpace(raw)) != 0 {
			t.Error("unexpected GET body")
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(step.code)
		_, _ = io.WriteString(w, step.reply)
	}))
	defer s.Close()
	got, err := run(ctx, s.URL, lists)
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	want := staticMapReport{
		Listed: "alice", Conflict: true, Revision: "3", State: "ready", Node: "node-uid",
		UnknownKind: true, UnknownVersion: true, UnknownGroup: true,
	}
	if got != want || position != len(script) {
		t.Fatalf("mapped operations = %+v after %d requests, want %+v after %d", got, position, want, len(script))
	}
}
