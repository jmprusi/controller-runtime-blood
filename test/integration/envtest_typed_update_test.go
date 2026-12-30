//go:build envtest

package integration

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func greetingMessage(t *testing.T, item *unstructured.Unstructured) string {
	t.Helper()
	message, ok, err := unstructured.NestedString(item.Object, "spec", "message")
	checkAPI(t, err)
	if !ok {
		t.Fatal("missing spec.message")
	}
	return message
}

func upstreamTypedUpdate(t *testing.T, ctx context.Context, cfg *rest.Config, ns string) {
	t.Helper()
	raw, err := client.NewWithWatch(cfg, client.Options{})
	checkAPI(t, err)
	denied := errors.New("write rejected")
	transform := func(obj client.Object, to string, delegate func(client.Object) error) error {
		original := obj.(*unstructured.Unstructured)
		if greetingMessage(t, original) == "forbidden" {
			return denied
		}
		next := original.DeepCopy()
		next.Object["spec"] = map[string]any{"message": to}
		if err := delegate(next); err != nil {
			return err
		}
		*original = *next
		return nil
	}
	api := interceptor.NewClient(raw, interceptor.Funcs{
		Create: func(ctx context.Context, next client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			return transform(obj, "created", func(x client.Object) error { return next.Create(ctx, x, opts...) })
		},
		Update: func(ctx context.Context, next client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			return transform(obj, "updated", func(x client.Object) error { return next.Update(ctx, x, opts...) })
		},
	})
	set := func(obj *unstructured.Unstructured, message string) *unstructured.Unstructured {
		next := obj.DeepCopy()
		next.Object["spec"] = map[string]any{"message": message}
		return next
	}
	current := upstreamGreeting()
	current.SetName("sample")
	current.SetNamespace(ns)
	current.SetLabels(map[string]string{"other": "keep"})
	current.SetAnnotations(map[string]string{"example.com/source": "original"})
	current = set(current, "draft")
	writer, health, strict := client.FieldOwner("writer"), client.FieldOwner("health"), client.FieldValidation("Strict")
	checkAPI(t, api.Create(ctx, current, writer, strict))
	if greetingMessage(t, current) != "created" || current.GetResourceVersion() == "" {
		t.Fatal("unexpected POST result")
	}
	if err := api.Update(ctx, set(current, "forbidden"), writer, strict); !errors.Is(err, denied) {
		t.Fatalf("expected local rejection: %v", err)
	}
	preview := set(current, "draft")
	checkAPI(t, api.Update(ctx, preview, writer, strict, client.DryRunAll))
	if greetingMessage(t, preview) != "updated" || preview.GetUID() != current.GetUID() {
		t.Fatal("bad preview")
	}
	changed := set(current, "draft")
	checkAPI(t, api.Update(ctx, changed, writer, strict))
	if greetingMessage(t, changed) != "updated" || changed.GetResourceVersion() == current.GetResourceVersion() {
		t.Fatal("bad PUT acknowledgment")
	}
	status := map[string]any{"ready": true, "observedGeneration": int64(2)}
	current.Object["status"] = status
	if err := api.Status().Update(ctx, current, health, strict); !apierrors.IsConflict(err) {
		t.Fatalf("stale status: %v", err)
	}
	stale := set(changed, "draft")
	changed.Object["status"] = status
	checkAPI(t, api.Status().Update(ctx, changed, health, strict))
	if err := api.Update(ctx, stale, writer, strict); !apierrors.IsConflict(err) {
		t.Fatalf("stale parent: %v", err)
	}
	checkAPI(t, raw.Update(ctx, set(changed, "unwrapped"), writer, strict))
}

type typedPutStep struct {
	method, message, owner string
	dry                    bool
}

// The service account cannot GET or PATCH. Each step must consume the
// previous response. The final unwrapped update leaves status unchanged.
func TestKubernetesTypedUpdate(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := createScopedOperator(t, cfg, "typed-update-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{"lab.example"}, Resources: []string{"greetings"}, Verbs: []string{"create", "update"}},
				{APIGroups: []string{"lab.example"}, Resources: []string{"greetings/status"}, Verbs: []string{"update"}},
			})
			c.awaitNamespacedAccess(t, "lab.example", "greetings", "update", "")
			roots := "/apis/lab.example/v1/namespaces/" + c.ns + "/greetings"
			var mu sync.Mutex
			var got []typedPutStep
			var revisions, ids []string
			var codes []int
			_, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, action string) bool {
				if !strings.Contains(action, roots) {
					return false
				}
				body, err := io.ReadAll(r.Body)
				r.Body = io.NopCloser(bytes.NewReader(body))
				var obj unstructured.Unstructured
				if err != nil || obj.UnmarshalJSON(body) != nil {
					t.Error("expected complete JSON object")
					return false
				}
				message, ok, err := unstructured.NestedString(obj.Object, "spec", "message")
				q := r.URL.Query()
				if err != nil || !ok || q.Get("fieldValidation") != "Strict" || obj.GetName() != "sample" || obj.GetNamespace() != c.ns ||
					obj.GetAPIVersion() != "lab.example/v1" || obj.GetKind() != "Greeting" || obj.GetAnnotations()["example.com/source"] != "original" || obj.GetLabels()["other"] != "keep" {
					t.Error("lost identity, annotations, labels, spec or field validation")
				}
				mu.Lock()
				got = append(got, typedPutStep{strings.Replace(action, " "+roots, "", 1), message, q.Get("fieldManager"), q.Get("dryRun") == "All"})
				revisions = append(revisions, obj.GetResourceVersion())
				ids = append(ids, string(obj.GetUID()))
				mu.Unlock()
				return false
			}, func(r *http.Response) {
				if strings.Contains(r.Request.URL.Path, roots) {
					mu.Lock()
					codes = append(codes, r.StatusCode)
					mu.Unlock()
				}
			})
			if binary == "upstream" {
				upstreamTypedUpdate(t, ctx, front, c.ns)
			} else {
				cmd := c.configured(ctx, binary, "--typed-update")
				cmd.Stdin = strings.NewReader(c.ns)
				if data, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("typed update: %v %s", err, data)
				}
			}
			obj, err := c.greetings.Get(ctx, "sample", metav1.GetOptions{})
			checkAPI(t, err)
			state, _, err := unstructured.NestedMap(obj.Object, "status")
			checkAPI(t, err)
			if greetingMessage(t, obj) != "unwrapped" || obj.GetGeneration() != 3 || state["ready"] != true || state["observedGeneration"] != int64(2) ||
				obj.GetAnnotations()["example.com/source"] != "original" || obj.GetLabels()["other"] != "keep" {
				t.Fatal("incorrect saved object or status")
			}
			want := []typedPutStep{
				{"POST", "created", "writer", false},
				{"PUT/sample", "updated", "writer", true},
				{"PUT/sample", "updated", "writer", false},
				{"PUT/sample/status", "created", "health", false},
				{"PUT/sample/status", "updated", "health", false},
				{"PUT/sample", "updated", "writer", false},
				{"PUT/sample", "unwrapped", "writer", false},
			}
			mu.Lock()
			defer mu.Unlock()
			if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(codes, []int{201, 200, 200, 409, 200, 409, 200}) {
				t.Fatalf("unexpected writes: %+v, responses: %v", got, codes)
			}
			for i, id := range ids {
				if i == 0 && (id != "" || revisions[i] != "") || i > 0 && (id != string(obj.GetUID()) || revisions[i] == "") {
					t.Fatalf("incorrect identity at step %d", i)
				}
			}
			if revisions[1] != revisions[2] || revisions[2] != revisions[3] || revisions[3] == revisions[4] ||
				revisions[4] != revisions[5] || revisions[5] == revisions[6] || revisions[6] == obj.GetResourceVersion() {
				t.Fatalf("incorrect precondition chain: %v", revisions)
			}
		})
	}
}
