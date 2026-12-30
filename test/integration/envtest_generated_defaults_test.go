//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func upstreamDefaultedPlan(t *testing.T, ctx context.Context, c *testCluster) []*unstructured.Unstructured {
	t.Helper()
	api, err := client.New(c.cfg, client.Options{})
	checkAPI(t, err)
	apply := func(owner string, fields map[string]any) *unstructured.Unstructured {
		t.Helper()
		in := applyIntent{version: "lab.example/v1", kind: "WorkPlan", name: "plan", manager: owner, desired: fields}
		return in.execute(t, ctx, c, "upstream", api)
	}
	label := func(key string) map[string]any {
		return map[string]any{"metadata": map[string]any{"labels": map[string]any{key: "yes"}}}
	}
	// A label-only intent triggers the spec's empty object default. The
	// resulting fields must remain available to another owner without force.
	first := apply("team", label("team"))
	second := apply("scale", map[string]any{"spec": map[string]any{
		"replicas": int64(0), "enabled": false, "note": "", "optional": map[string]any{},
		"workers": []any{map[string]any{"name": "a"}, map[string]any{"name": "b", "enabled": false}},
	}})
	third := apply("scale", label("other"))
	last := third.DeepCopy()
	last.Object["spec"] = map[string]any{"replicas": nil, "mode": nil, "note": "manual"}
	checkAPI(t, api.Update(ctx, last, client.FieldOwner("editor")))
	return []*unstructured.Unstructured{first, second, third, last}
}

func planExpected(index int) map[string]any {
	spec := map[string]any{
		"service": map[string]any{"port": int64(8080)}, "replicas": int64(3), "enabled": true,
		"note": "cost $12 for ${region}", "mode": "auto",
	}
	switch index {
	case 1:
		spec["replicas"] = int64(0)
		spec["enabled"] = false
		spec["note"] = ""
		spec["optional"] = map[string]any{"delay": int64(15)}
		spec["workers"] = []any{map[string]any{"name": "a", "enabled": true}, map[string]any{"name": "b", "enabled": false}}
	case 3:
		spec["mode"] = nil
		spec["note"] = "manual"
	}
	return spec
}

func checkPlanOwnership(t *testing.T, item *unstructured.Unstructured, index int) {
	t.Helper()
	got := map[string]string{}
	for _, entry := range item.GetManagedFields() {
		if entry.Operation != metav1.ManagedFieldsOperationApply || entry.FieldsV1 == nil {
			continue
		}
		var fields map[string]any
		checkAPI(t, json.Unmarshal(entry.FieldsV1.Raw, &fields))
		spec, _, err := unstructured.NestedMap(fields, "f:spec")
		checkAPI(t, err)
		for key := range spec {
			if key == "." {
				continue
			}
			if got[key] != "" {
				t.Fatalf("field %s claimed twice", key)
			}
			got[key] = entry.Manager
		}
	}
	expected := map[string]string{}
	if index == 1 {
		for _, field := range []string{"replicas", "enabled", "note", "optional", "workers"} {
			expected["f:"+field] = "scale"
		}
	}
	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("step %d: apply fields %v want %v", index, got, expected)
	}
}

func TestKubernetesGeneratedDefaults(t *testing.T) {
	cfg, _ := startControlPlane(t)
	_, err := envtest.InstallCRDs(cfg, envtest.CRDInstallOptions{Paths: []string{"../../cmd/crdgen/testdata/work-plan.yaml"}, ErrorIfPathMissing: true})
	checkAPI(t, err)
	resource := schema.GroupVersionResource{Group: "lab.example", Version: "v1", Resource: "workplans"}
	for _, host := range []string{"upstream", "bloodclient", "fake"} {
		t.Run(host, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			ns := "plans-" + host
			var c *testCluster
			if host != "fake" {
				c = createScopedOperator(t, cfg, ns, []rbac.PolicyRule{{APIGroups: []string{resource.Group}, Resources: []string{resource.Resource}, Verbs: []string{"create", "patch", "update"}}})
				c.awaitNamespacedAccess(t, resource.Group, resource.Resource, "patch", "")
			}
			var observations []*unstructured.Unstructured
			if host == "upstream" {
				observations = upstreamDefaultedPlan(t, ctx, c)
			} else {
				var cmd *exec.Cmd
				if host == "fake" {
					cmd = exec.CommandContext(ctx, "../../.build/bloodclient", "--fake-defaults")
					cmd.Env = []string{"PATH=", "HOME=" + t.TempDir()}
				} else {
					cmd = c.configured(ctx, host, "--apply-defaults")
				}
				cmd.Stdin = strings.NewReader(ns)
				data, err := cmd.CombinedOutput()
				var rows []string
				if err != nil || json.Unmarshal(data, &rows) != nil {
					t.Fatalf("defaults: %v %.300s", err, data)
				}
				for _, raw := range rows {
					obj := new(unstructured.Unstructured)
					checkAPI(t, obj.UnmarshalJSON([]byte(raw)))
					observations = append(observations, obj)
				}
			}
			if len(observations) != 4 {
				t.Fatalf("got %d snapshots", len(observations))
			}
			for i, item := range observations {
				if item.GetName() != "plan" || item.GetNamespace() != ns || item.GetKind() != "WorkPlan" || item.GetUID() == "" ||
					item.GetUID() != observations[0].GetUID() || item.GetResourceVersion() == "" || item.GetLabels()["team"] != "yes" {
					t.Fatalf("step %d: object identity or label lost", i)
				}
				if !reflect.DeepEqual(item.Object["spec"], planExpected(i)) {
					t.Fatalf("step %d: spec %v want %v", i, item.Object["spec"], planExpected(i))
				}
				checkPlanOwnership(t, item, i)
			}
		})
	}
}
