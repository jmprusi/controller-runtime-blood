//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func upstreamPatchTransforms(t *testing.T, ctx context.Context, cfg *rest.Config, ns string) {
	t.Helper()
	base, err := client.NewWithWatch(cfg, client.Options{})
	checkAPI(t, err)
	denied := errors.New("patch rejected")
	api := wrapPatchTransform(base, func(kind types.PatchType, status bool, raw []byte) ([]byte, error) {
		if bytes.Contains(raw, []byte(`"forbidden"`)) {
			return nil, denied
		}
		replacement := "merged"
		if kind == types.ApplyPatchType {
			replacement = "applied"
		}
		if status {
			replacement += "-status"
		}
		return bytes.ReplaceAll(raw, []byte(`"draft"`), []byte(`"`+replacement+`"`)), nil
	})
	key := client.ObjectKey{Namespace: ns, Name: "sample"}
	read := func() *unstructured.Unstructured {
		t.Helper()
		obj := upstreamGreeting()
		checkAPI(t, base.Get(ctx, key, obj))
		return obj
	}
	obj := upstreamGreeting()
	obj.SetName(key.Name)
	obj.SetNamespace(ns)
	obj.Object["spec"] = map[string]any{"message": "draft"}
	checkAPI(t, api.Apply(ctx, client.ApplyConfigurationFromUnstructured(obj), client.FieldOwner("writer")))
	current := read()
	merge := func(c client.Client, item *unstructured.Unstructured, message string) error {
		target := item.DeepCopy()
		target.Object["spec"] = map[string]any{"message": message}
		return c.Patch(ctx, target, client.MergeFromWithOptions(item, client.MergeFromWithOptimisticLock{}))
	}
	if err := merge(api, current, "forbidden"); !errors.Is(err, denied) {
		t.Fatalf("expected local rejection: %v", err)
	}
	checkAPI(t, merge(api, current, "draft"))
	current = read()
	state := upstreamGreeting()
	state.SetName(key.Name)
	state.SetNamespace(ns)
	state.SetResourceVersion(current.GetResourceVersion())
	state.Object["status"] = map[string]any{"reason": "draft", "ready": true}
	checkAPI(t, api.Status().Apply(ctx, client.ApplyConfigurationFromUnstructured(state), client.FieldOwner("observer")))
	current = read()
	update := current.DeepCopy()
	checkAPI(t, unstructured.SetNestedField(update.Object, "draft", "status", "reason"))
	checkAPI(t, api.Status().Patch(ctx, update, client.MergeFromWithOptions(current, client.MergeFromWithOptimisticLock{})))
	current = read()
	checkAPI(t, merge(base, current, "draft"))
}

type patchHookStep struct {
	status                bool
	media, manager, value string
}

func TestKubernetesPatchTransform(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			c := createScopedOperator(t, cfg, "patch-hook-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{"lab.example"}, Resources: []string{"greetings"}, Verbs: []string{"create", "patch", "get"}},
				{APIGroups: []string{"lab.example"}, Resources: []string{"greetings/status"}, Verbs: []string{"patch"}},
			})
			c.awaitNamespacedAccess(t, "lab.example", "greetings", "patch", "")
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			path := "/apis/lab.example/v1/namespaces/" + c.ns + "/greetings/sample"
			var mu sync.Mutex
			var steps []patchHookStep
			var versions []string
			trace, front := proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
				if !strings.Contains(op, "/greetings") {
					return false
				}
				if op == "GET "+path {
					return false
				}
				status := op == "PATCH "+path+"/status"
				if !status && op != "PATCH "+path {
					t.Errorf("unexpected intercepted operation %s", op)
					return false
				}
				raw, err := io.ReadAll(r.Body)
				r.Body.Close()
				r.Body = io.NopCloser(bytes.NewReader(raw))
				var body map[string]any
				if err != nil || json.Unmarshal(raw, &body) != nil {
					t.Error("expected a JSON patch object")
					return false
				}
				head, field := "spec", "message"
				if status {
					head, field = "status", "reason"
				}
				value, ok, err := unstructured.NestedString(body, head, field)
				if err != nil || !ok {
					t.Error("missing patch field")
					return false
				}
				revision, _, _ := unstructured.NestedString(body, "metadata", "resourceVersion")
				media, _, _ := strings.Cut(r.Header.Get("Content-Type"), ";")
				mu.Lock()
				steps = append(steps, patchHookStep{status, media, r.URL.Query().Get("fieldManager"), value})
				versions = append(versions, revision)
				mu.Unlock()
				return false
			})
			if binary == "upstream" {
				upstreamPatchTransforms(t, ctx, front, c.ns)
			} else {
				cmd := c.configured(ctx, binary, "--patch-hook")
				cmd.Stdin = strings.NewReader(c.ns)
				if data, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("patch hook: %v %s", err, data)
				}
			}
			saved, err := c.greetings.Get(ctx, "sample", metav1.GetOptions{})
			checkAPI(t, err)
			reason, _, _ := unstructured.NestedString(saved.Object, "status", "reason")
			ready, _, _ := unstructured.NestedBool(saved.Object, "status", "ready")
			if !ready || reason != "merged-status" || greetingMessage(t, saved) != "draft" || saved.GetGeneration() != 3 {
				t.Fatal("unwrapped spec or status was lost")
			}
			typed, merge := string(types.ApplyPatchType), string(types.MergePatchType)
			expected := []patchHookStep{
				{false, typed, "writer", "applied"}, {false, merge, "", "merged"},
				{true, typed, "observer", "applied-status"}, {true, merge, "", "merged-status"},
				{false, merge, "", "draft"},
			}
			mu.Lock()
			defer mu.Unlock()
			if !reflect.DeepEqual(steps, expected) || trace.count("GET "+path) != 4 {
				t.Fatalf("patches %v, want %v and four reads", steps, expected)
			}
			if versions[0] != "" {
				t.Fatal("unexpected initial precondition")
			}
			seen := map[string]bool{"": true, saved.GetResourceVersion(): true}
			for _, v := range versions[1:] {
				if seen[v] {
					t.Fatalf("missing or reused optimistic guard %q", v)
				}
				seen[v] = true
			}
		})
	}
}
