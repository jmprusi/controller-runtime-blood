//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The generated type is for the fields a manager owns. A label-only
// configuration must omit even required spec fields, and a status writer
// must be able to distinguish false, zero or "" from omission.
type applyObservation struct {
	path, owner, revision string
	force, dry            bool
	fields                map[string]any
}

func TestKubernetesGeneratedApply(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "gen-"+binary, rbac.PolicyRule{APIGroups: []string{"lab.example"}, Resources: []string{"greetings"}, Verbs: []string{"create"}})
			var mu sync.Mutex
			var wire []applyObservation
			path := "/apis/lab.example/v1/namespaces/" + c.ns + "/greetings/sample"
			var versions []string
			var codes []int
			_, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
				if !strings.Contains(op, "/greetings/") {
					return false
				}
				if !strings.HasPrefix(op, "PATCH ") || !strings.HasPrefix(r.Header.Get("Content-Type"), "application/apply-patch+yaml") {
					t.Errorf("wrong request for generated apply: %s %s", op, r.Header.Get("Content-Type"))
					return false
				}
				r.Header.Set("Accept-Encoding", "identity")
				data, err := io.ReadAll(r.Body)
				r.Body.Close()
				r.Body = io.NopCloser(bytes.NewReader(data))
				var doc map[string]any
				if err != nil || json.Unmarshal(data, &doc) != nil {
					t.Errorf("invalid apply document")
					return false
				}
				meta, _ := doc["metadata"].(map[string]any)
				if doc["apiVersion"] != "lab.example/v1" || doc["kind"] != "Greeting" || meta["namespace"] != c.ns || meta["name"] != "sample" {
					t.Errorf("unexpected apply identity: %v", doc)
				}
				revision, _ := meta["resourceVersion"].(string)
				delete(meta, "namespace")
				delete(meta, "name")
				delete(meta, "resourceVersion")
				if len(meta) == 0 {
					delete(doc, "metadata")
				}
				delete(doc, "apiVersion")
				delete(doc, "kind")
				query := r.URL.Query()
				row := applyObservation{strings.TrimPrefix(op, "PATCH "), query.Get("fieldManager"), revision,
					query.Get("force") == "true", query.Get("dryRun") == "All", doc}
				mu.Lock()
				wire = append(wire, row)
				mu.Unlock()
				return false
			}, func(r *http.Response) {
				if r.Request.Method != http.MethodPatch || !strings.HasPrefix(r.Request.URL.Path, path) {
					return
				}
				data, err := io.ReadAll(r.Body)
				r.Body.Close()
				r.Body = io.NopCloser(bytes.NewReader(data))
				var item struct {
					Metadata metav1.ObjectMeta `json:"metadata"`
				}
				if err != nil || json.Unmarshal(data, &item) != nil {
					t.Error("could not decode apply response")
				}
				mu.Lock()
				versions = append(versions, item.Metadata.ResourceVersion)
				codes = append(codes, r.StatusCode)
				mu.Unlock()
			})
			spec := map[string]any{"spec": map[string]any{"message": "written"}}
			labels := map[string]any{"metadata": map[string]any{"labels": map[string]any{"team": "blue"}}}
			condition := func(name string) map[string]any {
				return map[string]any{"type": name, "status": "False", "observedGeneration": float64(0), "reason": "Waiting", "message": "",
					"lastTransitionTime": "2026-01-01T00:00:00Z"}
			}
			status := map[string]any{"status": map[string]any{"observedGeneration": float64(0), "ready": false, "reason": "", "conditions": []any{condition("Ready")}}}
			second := map[string]any{"status": map[string]any{"conditions": []any{condition("Synced")}}}
			if binary == "upstream" {
				up, err := client.New(front, client.Options{})
				checkAPI(t, err)
				send := func(in applyIntent) *unstructured.Unstructured {
					t.Helper()
					in.name, in.version, in.kind = "sample", "lab.example/v1", "Greeting"
					in.desired = (&unstructured.Unstructured{Object: in.desired}).DeepCopy().Object
					return in.execute(t, ctx, c, binary, up)
				}
				dry := send(applyIntent{manager: "writer", desired: spec, dry: true})
				if dry.GetResourceVersion() != "" {
					t.Fatal("preview was persisted")
				}
				first := send(applyIntent{manager: "writer", desired: spec})
				labeled := send(applyIntent{manager: "labeler", desired: labels})
				send(applyIntent{manager: "observer", observed: first, desired: status, force: true, conflict: true})
				current := send(applyIntent{manager: "observer", observed: labeled, desired: status})
				send(applyIntent{manager: "sync", observed: current, desired: second})
			} else {
				cmd := c.configured(ctx, binary, "--generated-apply")
				cmd.Stdin = strings.NewReader(c.ns)
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("generated client failed: %v %s", err, out)
				}
			}
			saved, err := c.greetings.Get(ctx, "sample", metav1.GetOptions{})
			checkAPI(t, err)
			state, ok, err := unstructured.NestedMap(saved.Object, "status")
			checkAPI(t, err)
			head, _ := state["conditions"].([]any)
			if !ok || state["ready"] != false || state["observedGeneration"] != int64(0) || state["reason"] != "" || len(head) != 2 ||
				saved.GetLabels()["team"] != "blue" || !reflect.DeepEqual(saved.Object["spec"], spec["spec"]) {
				t.Fatalf("partial writers lost each other's data: %v", saved)
			}
			compareGeneratedFake(t, ctx, saved)
			mu.Lock()
			defer mu.Unlock()
			if !reflect.DeepEqual(codes, []int{201, 201, 200, 409, 200, 200}) || versions[0] != "" || versions[5] != saved.GetResourceVersion() {
				t.Fatalf("unexpected apply responses: %v %v", codes, versions)
			}
			if len(wire) != 6 {
				t.Fatalf("expected 6 applies: %+v", wire)
			}
			seen := map[string]bool{}
			for i, row := range wire {
				if i < 3 && row.revision != "" {
					t.Fatalf("unexpected object revision at %d", i)
				}
				if i >= 3 && (row.revision == "" || seen[row.revision]) {
					t.Fatalf("missing or reused status guard: %v", wire)
				}
				seen[row.revision] = true
			}
			want := []applyObservation{
				{path, "writer", "", false, true, spec}, {path, "writer", "", false, false, spec}, {path, "labeler", "", false, false, labels},
				{path + "/status", "observer", versions[1], true, false, status},
				{path + "/status", "observer", versions[2], false, false, status},
				{path + "/status", "sync", versions[4], false, false, second},
			}
			if !reflect.DeepEqual(wire, want) {
				t.Fatalf("unexpected apply payloads\ngot  %+v\nwant %+v", wire, want)
			}
		})
	}
}

// Assert the same ownership boundary on the two apply endpoints. Compare
// field paths rather than serialization order, timestamps or internal IDs.
func greetingApplyFields(t *testing.T, item *unstructured.Unstructured) {
	t.Helper()
	expected := map[string]string{
		"f:spec/f:message":                          "writer",
		"f:metadata/f:labels/f:team":                "labeler",
		"f:status/f:ready":                          "observer",
		"f:status/f:reason":                         "observer",
		"f:status/f:observedGeneration":             "observer",
		`f:status/f:conditions/k:{"type":"Ready"}`:  "observer",
		`f:status/f:conditions/k:{"type":"Synced"}`: "sync",
	}
	owners := map[string]string{}
	entries := item.GetManagedFields()
	if len(entries) != 4 {
		t.Fatalf("expected four field managers, got %d", len(entries))
	}
	for _, entry := range entries {
		if entry.Operation != metav1.ManagedFieldsOperationApply || entry.FieldsV1 == nil || entry.APIVersion != "lab.example/v1" {
			t.Fatalf("invalid ownership entry for manager %s", entry.Manager)
		}
		var tree map[string]any
		checkAPI(t, json.Unmarshal(entry.FieldsV1.Raw, &tree))
		for path := range expected {
			_, found, err := unstructured.NestedMap(tree, strings.Split(path, "/")...)
			checkAPI(t, err)
			if !found {
				continue
			}
			sub := ""
			if strings.HasPrefix(path, "f:status/") {
				sub = "status"
			}
			if entry.Subresource != sub || owners[path] != "" {
				t.Fatalf("incorrect or overlapping ownership for %s on %q by %s", path, entry.Subresource, entry.Manager)
			}
			owners[path] = entry.Manager
		}
	}
	if !reflect.DeepEqual(owners, expected) {
		t.Fatalf("ownership mismatch: got %v, want %v", owners, expected)
	}
}

func greetingStatusByType(t *testing.T, item *unstructured.Unstructured) map[string]any {
	t.Helper()
	status, ok, err := unstructured.NestedMap(item.Object, "status")
	checkAPI(t, err)
	rows, _ := status["conditions"].([]any)
	if !ok || len(rows) != 2 {
		t.Fatal("missing status or condition entries")
	}
	conditions := map[string]any{}
	for _, raw := range rows {
		row, _ := raw.(map[string]any)
		key, _ := row["type"].(string)
		if key != "Ready" && key != "Synced" || conditions[key] != nil {
			t.Fatalf("unexpected or repeated condition %q", key)
		}
		conditions[key] = row
	}
	status["conditions"] = conditions
	return status
}

func compareGeneratedFake(t *testing.T, ctx context.Context, saved *unstructured.Unstructured) {
	t.Helper()
	greetingApplyFields(t, saved)
	cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--fake-generated-apply")
	cmd.Env = []string{"PATH=", "HOME=" + t.TempDir()}
	cmd.Stdin = strings.NewReader(saved.GetNamespace())
	data, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("offline apply: %v %.250s", err, data)
	}
	var fake unstructured.Unstructured
	checkAPI(t, fake.UnmarshalJSON(data))
	greetingApplyFields(t, &fake)
	if fake.GetUID() == "" || fake.GetResourceVersion() == "" || fake.GetNamespace() != saved.GetNamespace() ||
		fake.GetName() != saved.GetName() || fake.GroupVersionKind() != saved.GroupVersionKind() || fake.GetGeneration() != saved.GetGeneration() ||
		!reflect.DeepEqual(fake.GetLabels(), saved.GetLabels()) || !reflect.DeepEqual(fake.Object["spec"], saved.Object["spec"]) ||
		!reflect.DeepEqual(greetingStatusByType(t, &fake), greetingStatusByType(t, saved)) {
		t.Fatalf("offline and live apply disagree: offline %v, live %v", fake.Object, saved.Object)
	}
}
