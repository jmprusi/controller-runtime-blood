//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// Use the typed controllerutil path. In v0.25.3 converting an
// unstructured.Unstructured to its content can alias the callback's map.
// Removing status from the comparison copy can then delete the intended
// status as well. A registered type keeps the two representations distinct.
type statusGreeting struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata"`
	Spec              map[string]string `json:"spec"`
	Status            map[string]any    `json:"status,omitempty"`
}

func (in *statusGreeting) DeepCopyObject() runtime.Object {
	out := *in
	out.ObjectMeta = *in.ObjectMeta.DeepCopy()
	out.Spec = maps.Clone(in.Spec)
	out.Status = runtime.DeepCopyJSON(in.Status)
	return &out
}

// Exercise both endpoints of a CRD with a real status subresource. A writer
// at the gateway can change status between the two patches. A stale patch
// must fail without undoing or replaying the successful spec change.
func TestKubernetesCreateOrPatchStatus(t *testing.T) {
	cfg, _ := startControlPlane(t)
	const name = "welcome"
	for _, binary := range []string{"upstream", "reference", controllerLab, "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "patch-status-"+binary, rbac.PolicyRule{
				APIGroups: []string{"lab.example"}, Resources: []string{"greetings"}, Verbs: []string{"create"},
			})
			collection := "/apis/lab.example/v1/namespaces/" + c.ns + "/greetings"
			path := collection + "/" + name
			var intervene atomic.Bool
			trace, front := proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
				if op == "PATCH "+path+"/status" && intervene.Swap(false) {
					_, err := c.greetings.Patch(r.Context(), name, types.MergePatchType,
						[]byte(`{"status":{"reason":"Concurrent"}}`), metav1.PatchOptions{}, "status")
					if err != nil {
						t.Errorf("competing status write: %v", err)
					}
				}
				return false
			})
			var up client.Client
			if binary == "upstream" {
				var err error
				scheme := runtime.NewScheme()
				gv := schema.GroupVersion{Group: "lab.example", Version: "v1"}
				scheme.AddKnownTypeWithName(gv.WithKind("Greeting"), &statusGreeting{})
				metav1.AddToGroupVersion(scheme, gv)
				up, err = client.New(front, client.Options{Scheme: scheme})
				checkAPI(t, err)
			}
			read := func() *unstructured.Unstructured {
				t.Helper()
				obj, err := c.greetings.Get(ctx, name, metav1.GetOptions{})
				checkAPI(t, err)
				return obj
			}
			var uid types.UID
			maintain := func(message, reason, want string) *unstructured.Unstructured {
				t.Helper()
				var result struct {
					Operation string                    `json:"operation"`
					Object    unstructured.Unstructured `json:"object"`
				}
				obj := &result.Object
				before := []int{trace.count("POST " + collection), trace.count("PATCH " + path), trace.count("PATCH " + path + "/status")}
				var conflict bool
				if up != nil {
					typed := &statusGreeting{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.ns}}
					op, err := controllerutil.CreateOrPatch(ctx, up, typed, func() error {
						typed.Spec = map[string]string{"message": message}
						if reason == "" {
							delete(typed.Status, "reason")
						} else {
							if typed.Status == nil {
								typed.Status = map[string]any{}
							}
							typed.Status["reason"] = reason
						}
						return nil
					})
					conflict = apierrors.IsConflict(err)
					if !conflict {
						checkAPI(t, err)
					}
					result.Operation = string(op)
					if !conflict {
						obj.Object, err = runtime.DefaultUnstructuredConverter.ToUnstructured(typed)
						checkAPI(t, err)
					}
				} else {
					status := map[string]any{"reason": nil}
					if reason != "" {
						status["reason"] = reason
					}
					data, err := json.Marshal(map[string]any{"spec": map[string]string{"message": message}, "status": status})
					checkAPI(t, err)
					cmd := c.configured(ctx, binary, "client", "kubeconfig", "create-or-patch", "lab.example/v1", "Greeting",
						"--namespace="+c.ns, "--name="+name, "--with-status", "--http2", "--kubeconfig-server-options")
					if binary == "bloodclient" {
						data, err = json.Marshal(map[string]string{"kind": "Greeting", "ns": c.ns, "name": name, "verb": "patch", "message": message, "reason": reason})
						checkAPI(t, err)
						cmd = c.configured(ctx, binary, "--edit-object")
					}
					cmd.Stdin = bytes.NewReader(data)
					out, err := cmd.CombinedOutput()
					conflict = err != nil && bytes.Contains(out, []byte("409"))
					if err != nil && !conflict {
						t.Fatalf("%s: %v: %s", want, err, out)
					}
					if !conflict {
						checkAPI(t, json.Unmarshal(out, &result))
					}
				}
				writes := []int{trace.count("POST "+collection) - before[0], trace.count("PATCH "+path) - before[1], trace.count("PATCH "+path+"/status") - before[2]}
				expected := map[string][]int{
					"created": {1, 0, 0}, "updated": {0, 1, 0}, "unchanged": {0, 0, 0},
					"updatedStatus": {0, 1, 1}, "updatedStatusOnly": {0, 0, 1}, "conflict": {0, 1, 1},
				}
				if !reflect.DeepEqual(writes, expected[want]) || conflict != (want == "conflict") {
					t.Fatalf("%s: got create, patch, status counts %v and conflict=%v", want, writes, conflict)
				}
				live := read()
				if uid == "" {
					uid = live.GetUID()
				}
				actual, _, _ := unstructured.NestedString(live.Object, "spec", "message")
				observed, present, _ := unstructured.NestedString(live.Object, "status", "reason")
				if want == "created" {
					reason = ""
				}
				if conflict {
					reason = "Concurrent"
				}
				if actual != message || observed != reason || present != (reason != "") || uid == "" || live.GetUID() != uid {
					t.Fatalf("%s: unexpected stored object %+v, returned %+v", want, live.Object, obj.Object)
				}
				if want != "created" {
					ready, ok, err := unstructured.NestedBool(live.Object, "status", "ready")
					if !ok || !ready || err != nil {
						t.Fatalf("%s: lost external status %+v", want, live.Object["status"])
					}
				}
				if !conflict && (result.Operation != want || obj.GetUID() != uid || obj.GetResourceVersion() != live.GetResourceVersion() ||
					!reflect.DeepEqual(obj.Object["spec"], live.Object["spec"]) || !reflect.DeepEqual(obj.Object["status"], live.Object["status"])) {
					t.Fatalf("want %s to return the persisted object, got %s %+v, stored %+v", want, result.Operation, obj.Object, live.Object)
				}
				return live
			}
			maintain("first", "Initializing", "created")
			fixture, err := c.greetings.Patch(ctx, name, types.MergePatchType, []byte(`{"status":{"ready":true}}`), metav1.PatchOptions{}, "status")
			checkAPI(t, err)
			if ready, ok, _ := unstructured.NestedBool(fixture.Object, "status", "ready"); !ok || !ready {
				t.Fatalf("external status write failed: %+v", fixture.Object)
			}
			first := maintain("first", "Initializing", "updatedStatusOnly")
			if repeat := maintain("first", "Initializing", "unchanged"); repeat.GetResourceVersion() != first.GetResourceVersion() {
				t.Error("unchanged intent advanced revision")
			}
			maintain("second", "Initializing", "updated")
			maintain("third", "Settled", "updatedStatus")
			maintain("third", "", "updatedStatusOnly")
			maintain("third", "", "unchanged")
			intervene.Store(true)
			maintain("fourth", "Done", "conflict")
			maintain("fourth", "Done", "updatedStatusOnly")
		})
	}
}
