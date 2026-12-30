//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	autoscaling "k8s.io/api/autoscaling/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type liveScaleResult struct {
	UID      string  `json:"uid"`
	Initial  string  `json:"initial"`
	Preview  string  `json:"preview"`
	Written  string  `json:"written"`
	Final    string  `json:"final"`
	Selector string  `json:"selector"`
	Counts   []int32 `json:"counts"`
	Actual   []int32 `json:"actual"`
}

func upstreamScale(t *testing.T, ctx context.Context, cfg *rest.Config, ns string) liveScaleResult {
	t.Helper()
	c, err := client.New(cfg, client.Options{})
	checkAPI(t, err)
	parent := &apps.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "demo"}}
	sc := c.SubResource("scale")
	start := &autoscaling.Scale{}
	checkAPI(t, sc.Get(ctx, parent, start))
	dry := start.DeepCopy()
	dry.Spec.Replicas = 4
	checkAPI(t, sc.Update(ctx, parent, client.WithSubResourceBody(dry), client.DryRunAll))
	written := start.DeepCopy()
	written.Spec.Replicas = 0
	checkAPI(t, sc.Update(ctx, parent, client.WithSubResourceBody(written)))
	stale := start.DeepCopy()
	stale.Spec.Replicas = 8
	if err := sc.Update(ctx, parent, client.WithSubResourceBody(stale)); !apierrors.IsConflict(err) {
		t.Fatalf("expected a stale scale conflict, got %v", err)
	}
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(apps.SchemeGroupVersion.WithKind("Deployment"))
	obj.SetName("demo")
	obj.SetNamespace(ns)
	body := &unstructured.Unstructured{}
	body.SetGroupVersionKind(autoscaling.SchemeGroupVersion.WithKind("Scale"))
	body.SetName("demo")
	body.SetNamespace(ns)
	body.Object["spec"] = map[string]any{"replicas": int64(7)}
	err = sc.Apply(ctx, client.ApplyConfigurationFromUnstructured(obj), client.FieldOwner("scaler"), client.ForceOwnership,
		&client.SubResourceApplyOptions{SubResourceBody: client.ApplyConfigurationFromUnstructured(body)})
	checkAPI(t, err)
	last := &autoscaling.Scale{}
	checkAPI(t, sc.Get(ctx, parent, last))
	return liveScaleResult{
		UID: string(start.UID), Initial: start.ResourceVersion, Preview: dry.ResourceVersion, Written: written.ResourceVersion,
		Final: last.ResourceVersion, Selector: last.Status.Selector,
		Counts: []int32{start.Spec.Replicas, dry.Spec.Replicas, written.Spec.Replicas, last.Spec.Replicas},
		Actual: []int32{start.Status.Replicas, dry.Status.Replicas, written.Status.Replicas, last.Status.Replicas},
	}
}

func createScaleFixture(t *testing.T, ctx context.Context, c *testCluster) *apps.Deployment {
	t.Helper()
	deployments := c.admin.AppsV1().Deployments(c.ns)
	labels := map[string]string{"app": "demo"}
	obj, err := deployments.Create(ctx, &apps.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Labels: map[string]string{"keep": "yes"}},
		Spec: apps.DeploymentSpec{Replicas: new(int32(3)), Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: core.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: core.PodSpec{
				Containers: []core.Container{{Name: "app", Image: "example.invalid/app:v1"}},
			}},
		},
	}, metav1.CreateOptions{})
	checkAPI(t, err)
	obj.Status.Replicas = 2
	obj, err = deployments.UpdateStatus(ctx, obj, metav1.UpdateOptions{})
	checkAPI(t, err)
	return obj
}

// The test identity can scale a single deployment and has no access to the
// parent. Observe both the cross-group wire type and the persisted object.
func TestKubernetesScale(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "scale-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"watch"}},
				{APIGroups: []string{"apps"}, Resources: []string{"deployments/scale"}, ResourceNames: []string{"demo"}, Verbs: []string{"get", "update", "patch"}},
			})
			deployments := c.admin.AppsV1().Deployments(c.ns)
			obj := createScaleFixture(t, ctx, c)
			trace, front := proxyKubeconfigProtocol(t, c, true)
			var result liveScaleResult
			if binary == "upstream" {
				result = upstreamScale(t, ctx, front, c.ns)
			} else {
				cmd := c.configured(ctx, binary, "--scale")
				cmd.Stdin = strings.NewReader(c.ns)
				out, err := cmd.CombinedOutput()
				if err != nil || json.Unmarshal(out, &result) != nil {
					t.Fatalf("scale: %v %s", err, out)
				}
			}
			saved, err := deployments.Get(ctx, "demo", metav1.GetOptions{})
			checkAPI(t, err)
			if result.UID != string(obj.UID) || result.Initial != obj.ResourceVersion || result.Preview != obj.ResourceVersion ||
				result.Written == "" || result.Written == result.Initial || result.Written == result.Final || result.Final != saved.ResourceVersion ||
				result.Selector != "app=demo" || !slices.Equal(result.Counts, []int32{3, 4, 0, 7}) || !slices.Equal(result.Actual, []int32{2, 2, 2, 2}) ||
				*saved.Spec.Replicas != 7 || saved.Status.Replicas != 2 || saved.Generation != obj.Generation+2 || saved.Labels["keep"] != "yes" {
				t.Fatalf("scale result %+v, parent %s generation %d spec %d status %d", result, saved.ResourceVersion, saved.Generation, *saved.Spec.Replicas, saved.Status.Replicas)
			}
			base := "/apis/apps/v1/namespaces/" + c.ns + "/deployments/demo"
			for verb, n := range map[string]int{"GET": 2, "PUT": 3, "PATCH": 1} {
				if trace.count(verb+" "+base) != 0 || trace.count(verb+" "+base+"/scale") != n {
					t.Fatalf("wrong %s requests against deployment or scale", verb)
				}
			}
		})
	}
}
