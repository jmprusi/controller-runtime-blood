//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	autoscaling "k8s.io/api/autoscaling/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (c *testCluster) testWrites(t *testing.T, binary string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	run := func(body string, args ...string) []byte {
		t.Helper()
		args = append([]string{"client", "in-cluster"}, args...)
		cmd := c.command(ctx, binary, append(args, "--namespace="+c.ns)...)
		cmd.Stdin = strings.NewReader(body)
		data, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %v %s", args, err, data)
		}
		return data
	}
	configs := c.admin.CoreV1().ConfigMaps(c.ns)
	get := metav1.GetOptions{}
	const body = `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"target","labels":{"demo":"yes"}},"data":{"existing":"kept"}}`
	run(body, "create", "v1", "ConfigMap", "--dry-run", "--field-validation=Strict")
	if _, err := configs.Get(ctx, "target", get); !apierrors.IsNotFound(err) {
		t.Fatalf("dry run persisted ConfigMap: %v", err)
	}
	run(body, "apply", "v1", "ConfigMap", "--name=target", "--field-manager=fixture", "--field-validation=Strict")
	run(`{"data":{"note":"patched"}}`, "patch", "v1", "ConfigMap", "--name=target", "--patch-type=strategic")
	run(`[{"op":"test","path":"/data/note","value":"patched"},{"op":"replace","path":"/data/note","value":"done"}]`,
		"patch", "v1", "ConfigMap", "--name=target", "--patch-type=json")
	cm, err := configs.Get(ctx, "target", get)
	checkAPI(t, err)
	if cm.Data["existing"] != "kept" || cm.Data["note"] != "done" {
		t.Fatalf("unexpected merged data: %v", cm.Data)
	}
	run("", "delete", "v1", "ConfigMap", "--name=target", "--dry-run", "--precondition-uid="+string(cm.UID), "--precondition-resource-version="+cm.ResourceVersion)
	_, err = configs.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "keep"}}, metav1.CreateOptions{})
	checkAPI(t, err)
	// Request one item per page and exclude an intervening object. An API
	// server may send a continuation on a page with no matching objects.
	for _, name := range []string{"a", "z"} {
		_, err = configs.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{
			Name: name, Labels: map[string]string{"demo": "yes"},
		}}, metav1.CreateOptions{})
		checkAPI(t, err)
	}
	first := run("", "list", "v1", "ConfigMap", "--label-selector=demo=yes", "--limit=1")
	var page core.ConfigMapList
	checkAPI(t, json.Unmarshal(first, &page))
	if len(page.Items) != 1 || page.Continue == "" || page.ResourceVersion == "" {
		t.Fatalf("expected a real cursor from kube-apiserver: %s", first)
	}
	rawList := run("", "list", "v1", "ConfigMap", "--label-selector=demo=yes", "--limit=1", "--all-pages", "--resource-version="+page.ResourceVersion)
	var all core.ConfigMapList
	checkAPI(t, json.Unmarshal(rawList, &all))
	if all.Kind != "ConfigMapList" || all.APIVersion != "v1" || all.ResourceVersion == "" || all.Continue != "" || all.RemainingItemCount != nil ||
		len(all.Items) != 3 || all.Items[0].Name != "a" || all.Items[1].UID != cm.UID ||
		all.Items[1].Data["existing"] != "kept" || all.Items[2].Name != "z" {
		t.Fatalf("expected all three selected objects: %s", rawList)
	}
	// The API server negotiates metadata on individual reads and on each
	// page. Both helpers must preserve identity while omitting object data.
	partial := run("", "get", "v1", "ConfigMap", "--name=target", "--metadata-only")
	var projected metav1.PartialObjectMetadata
	checkAPI(t, json.Unmarshal(partial, &projected))
	if projected.Kind != "PartialObjectMetadata" || projected.APIVersion != "meta.k8s.io/v1" || projected.UID != cm.UID ||
		projected.Labels["demo"] != "yes" || projected.ResourceVersion != cm.ResourceVersion {
		t.Fatalf("metadata get did not preserve identity: %s", partial)
	}
	var fields map[string]json.RawMessage
	checkAPI(t, json.Unmarshal(partial, &fields))
	if len(fields) != 3 || fields["metadata"] == nil {
		t.Fatalf("metadata get leaked non-metadata fields: %v", fields)
	}
	empty := run("", "list", "v1", "ConfigMap", "--label-selector=demo=absent", "--limit=1", "--all-pages", "--metadata-only")
	var emptyList metav1.PartialObjectMetadataList
	checkAPI(t, json.Unmarshal(empty, &emptyList))
	if emptyList.ResourceVersion == "" || emptyList.Items == nil || len(emptyList.Items) != 0 {
		t.Fatalf("expected an empty projected list with a valid revision: %s", empty)
	}
	summary := run("", "list", "v1", "ConfigMap", "--label-selector=demo=yes", "--limit=1", "--all-pages", "--metadata-only")
	var projectedList metav1.PartialObjectMetadataList
	checkAPI(t, json.Unmarshal(summary, &projectedList))
	if projectedList.APIVersion != "meta.k8s.io/v1" || projectedList.Kind != "PartialObjectMetadataList" ||
		len(projectedList.Items) != 3 || projectedList.Items[1].UID != cm.UID || projectedList.Continue != "" {
		t.Fatalf("metadata list did not retain the selected revisions: %s", summary)
	}
	// The example callback reads each selected key. Missing or unauthorized
	// requests cannot deadlock the test because its enclosing context expires.
	read := c.configured(ctx, binary, "requests", "kubeconfig", "v1", "ConfigMap", c.ns, "--selector=demo=yes", "--field-selector=metadata.name!=z", "--workers=2", "--list-page-size=1", "--metadata-only", "--max-attempts=2")
	if out, err := read.CombinedOutput(); err != nil {
		t.Fatalf("keyed requests with explicit kubeconfig: %v %s", err, out)
	}
	run("", "delete-collection", "v1", "ConfigMap", "--label-selector=demo=yes", "--dry-run")
	_, err = configs.Get(ctx, "target", get)
	checkAPI(t, err)
	run("", "delete-collection", "v1", "ConfigMap", "--label-selector=demo=yes")
	if _, err := configs.Get(ctx, "target", get); !apierrors.IsNotFound(err) {
		t.Fatalf("matching ConfigMap survived: %v", err)
	}
	_, err = configs.Get(ctx, "keep", get)
	checkAPI(t, err)

	// Envtest has no workload controller. This only exercises the API's
	// Scale subresource, including its distinct group, kind and permissions.
	labels := map[string]string{"app": "scale-fixture"}
	deployments := c.admin.AppsV1().Deployments(c.ns)
	_, err = deployments.Create(ctx, &apps.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "web"},
		Spec: apps.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: core.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: core.PodSpec{Containers: []core.Container{{Name: "web", Image: "example.invalid/test"}}}},
		},
	}, metav1.CreateOptions{})
	checkAPI(t, err)
	const scaleBody = `{"apiVersion":"autoscaling/v1","kind":"Scale","spec":{"replicas":3}}`
	run(scaleBody, "patch", "apps/v1", "Deployment", "--name=web", "--subresource=scale")
	raw := run("", "get", "apps/v1", "Deployment", "--name=web", "--subresource=scale")
	var scale autoscaling.Scale
	checkAPI(t, json.Unmarshal(raw, &scale))
	if scale.Spec.Replicas != 3 || scale.APIVersion != "autoscaling/v1" || scale.Kind != "Scale" {
		t.Fatalf("unexpected scale: %s", raw)
	}
}
