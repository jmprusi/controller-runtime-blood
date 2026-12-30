//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// Canonicalize just the application fields. The built-in fake has its own
// UID and revision clock, and no server-side timestamps or admission.
func poolOwnership(t *testing.T, obj *unstructured.Unstructured) map[string]string {
	t.Helper()
	got := map[string]string{}
	ports, _, err := unstructured.NestedSlice(obj.Object, "spec", "ports")
	checkAPI(t, err)
	for _, row := range ports {
		port := row.(map[string]any)
		if port["port"] != int64(80) {
			t.Fatalf("invalid port: %v", row)
		}
		k := "target:" + port["protocol"].(string)
		if _, ok := got[k]; ok {
			t.Fatalf("duplicate port: %v", row)
		}
		got[k] = port["target"].(string)
	}
	regions, _, err := unstructured.NestedStringSlice(obj.Object, "spec", "regions")
	checkAPI(t, err)
	for _, region := range regions {
		k := "member:" + region
		if _, ok := got[k]; ok {
			t.Fatalf("duplicate region: %s", region)
		}
		got[k] = "yes"
	}
	owners := map[string][]string{}
	for _, entry := range obj.GetManagedFields() {
		if entry.Operation != metav1.ManagedFieldsOperationApply || entry.FieldsV1 == nil {
			continue
		}
		var tree map[string]any
		checkAPI(t, json.Unmarshal(entry.FieldsV1.Raw, &tree))
		members, _, err := unstructured.NestedMap(tree, "f:spec", "f:regions")
		checkAPI(t, err)
		for key := range members {
			if key == "." {
				continue
			}
			owners[key] = append(owners[key], entry.Manager)
		}
		rows, _, err := unstructured.NestedMap(tree, "f:spec", "f:ports")
		checkAPI(t, err)
		for key, fields := range rows {
			if key == "." {
				continue
			}
			if _, ok := fields.(map[string]any)["f:target"]; ok {
				owners[key] = append(owners[key], entry.Manager)
			}
		}
	}
	for k, list := range owners {
		slices.Sort(list)
		got[k] = strings.Join(list, ",")
	}
	return got
}

func TestKubernetesGeneratedCollections(t *testing.T) {
	cfg, _ := startControlPlane(t)
	_, err := envtest.InstallCRDs(cfg, envtest.CRDInstallOptions{Paths: []string{"../../cmd/crdgen/testdata/endpoint-pool.yaml"}, ErrorIfPathMissing: true})
	checkAPI(t, err)
	admin, err := dynamic.NewForConfig(cfg)
	checkAPI(t, err)
	resource := schema.GroupVersionResource{Group: "lab.example", Version: "v1", Resource: "endpointpools"}
	const (
		tcp    = `k:{"port":80,"protocol":"TCP"}`
		udp    = `k:{"port":80,"protocol":"UDP"}`
		west   = `v:"west"`
		east   = `v:"east"`
		common = `v:"common"`
		north  = `v:"north"`
	)
	want := []map[string]string{
		{"target:TCP": "web", tcp: "alpha", "member:west": "yes", west: "alpha", "member:common": "yes", common: "alpha"},
		{"target:TCP": "web", tcp: "alpha", "target:UDP": "dns", udp: "beta", "member:west": "yes", west: "alpha", "member:common": "yes", common: "alpha,beta", "member:east": "yes", east: "beta"},
		{"target:TCP": "web", tcp: "alpha", "target:UDP": "dns", udp: "beta", "member:north": "yes", north: "alpha", "member:common": "yes", common: "beta", "member:east": "yes", east: "beta"},
		{"target:TCP": "proxy", tcp: "beta", "member:north": "yes", north: "alpha", "member:east": "yes", east: "beta"},
	}
	for _, host := range []string{"upstream", "bloodclient", "fake"} {
		t.Run(host, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			ns := "pools-" + host
			var c *testCluster
			if host != "fake" {
				c = provisionOperator(t, cfg, ns, rbac.PolicyRule{APIGroups: []string{resource.Group}, Resources: []string{resource.Resource}, Verbs: []string{"patch", "create"}})
			}
			var observations []*unstructured.Unstructured
			if host == "upstream" {
				up, err := client.New(c.cfg, client.Options{})
				checkAPI(t, err)
				send := func(owner, proto, target string, regions []any, conflict, force bool) {
					t.Helper()
					port := map[string]any{"port": int64(80), "protocol": proto, "target": target}
					in := applyIntent{version: "lab.example/v1", kind: "EndpointPool", name: "pool", manager: owner, force: force, conflict: conflict,
						desired: map[string]any{"spec": map[string]any{"ports": []any{port}, "regions": regions}}}
					if item := in.execute(t, ctx, c, host, up); item != nil {
						observations = append(observations, item)
					}
				}
				send("alpha", "TCP", "web", []any{"west", "common"}, false, false)
				send("beta", "UDP", "dns", []any{"east", "common"}, false, false)
				send("alpha", "TCP", "web", []any{"north"}, false, false)
				send("beta", "TCP", "proxy", []any{"east"}, true, false)
				send("beta", "TCP", "proxy", []any{"east"}, false, true)
			} else {
				var cmd *exec.Cmd
				if host == "fake" {
					cmd = exec.CommandContext(ctx, "../../.build/bloodclient", "--fake-collections")
					cmd.Env = []string{"PATH=", "HOME=" + t.TempDir()}
				} else {
					cmd = c.configured(ctx, host, "--apply-collections")
				}
				cmd.Stdin = strings.NewReader(ns)
				out, err := cmd.CombinedOutput()
				var rows []string
				if err != nil || json.Unmarshal(out, &rows) != nil {
					t.Fatalf("%v %s", err, out)
				}
				for _, raw := range rows {
					item := &unstructured.Unstructured{}
					checkAPI(t, item.UnmarshalJSON([]byte(raw)))
					observations = append(observations, item)
				}
			}
			if len(observations) != len(want) {
				t.Fatalf("received %d snapshots", len(observations))
			}
			for i, item := range observations {
				if item.GetNamespace() != ns || item.GetName() != "pool" || item.GetKind() != "EndpointPool" ||
					item.GetUID() == "" || item.GetUID() != observations[0].GetUID() || item.GetResourceVersion() == "" ||
					(i > 0 && item.GetResourceVersion() == observations[i-1].GetResourceVersion()) {
					t.Fatalf("identity changed or revision missing at %d: %v", i, item)
				}
				if got := poolOwnership(t, item); !reflect.DeepEqual(got, want[i]) {
					t.Fatalf("apply %d, got %v, want %v", i, got, want[i])
				}
			}
			saved, err := admin.Resource(resource).Namespace(ns).Get(ctx, "pool", metav1.GetOptions{})
			if host == "fake" {
				if !apierrors.IsNotFound(err) {
					t.Fatalf("fake touched cluster: %v", err)
				}
				return
			}
			checkAPI(t, err)
			if saved.GetResourceVersion() != observations[3].GetResourceVersion() || !reflect.DeepEqual(poolOwnership(t, saved), want[3]) {
				t.Fatalf("final object does not match server reply: %v", saved)
			}
		})
	}
}
