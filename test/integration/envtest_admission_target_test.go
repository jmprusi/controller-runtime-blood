//go:build envtest

package integration

import (
	"context"
	"strings"
	"testing"
	"time"

	admission "k8s.io/api/admissionregistration/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// The real apiserver sends an autoscaling/v1 Scale for an apps/v1 request.
// Require a policy-specific denial before accepting any successful request.
// A dry run doubles as the probe while the server learns the webhook.
func TestKubernetesAdmissionTarget(t *testing.T) {
	cfg, opts := startControlPlane(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := provisionScopedOperator(t, cfg, "admit-scale", []rbac.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"watch"}},
		{APIGroups: []string{"apps"}, Resources: []string{"deployments/scale"}, ResourceNames: []string{"demo"}, Verbs: []string{"get", "update"}},
	})
	original := createScaleFixture(t, ctx, c)
	worker, err := kubernetes.NewForConfig(c.cfg)
	checkAPI(t, err)
	api := worker.AppsV1().Deployments(c.ns)
	checkParent := func(wantReplicas int32, generation int64) {
		t.Helper()
		current, err := c.admin.AppsV1().Deployments(c.ns).Get(ctx, "demo", metav1.GetOptions{})
		checkAPI(t, err)
		if current.UID != original.UID || current.Generation != generation || current.Spec.Replicas == nil ||
			*current.Spec.Replicas != wantReplicas || current.Status.Replicas != 2 || current.Labels["keep"] != "yes" {
			t.Fatalf("unexpected parent after scaling, want generation %d and %d replicas, got generation %d", generation, wantReplicas, current.Generation)
		}
	}

	endpoint := startWebhook(t, "bloodclient", opts, nil) + "/validate-scale"
	const name = "scale.lab.example"
	effect := admission.SideEffectClassNone
	timeout := int32(3)
	opts.ValidatingWebhooks = []*admission.ValidatingWebhookConfiguration{{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Webhooks: []admission.ValidatingWebhook{{
			Name: name, AdmissionReviewVersions: []string{"v1"}, SideEffects: &effect, TimeoutSeconds: &timeout,
			ClientConfig: admission.WebhookClientConfig{URL: &endpoint, CABundle: opts.LocalServingCAData},
			Rules: []admission.RuleWithOperations{{
				Operations: []admission.OperationType{admission.Update},
				Rule:       admission.Rule{APIGroups: []string{"apps"}, APIVersions: []string{"v1"}, Resources: []string{"deployments/scale"}},
			}},
		}},
	}}
	checkAPI(t, opts.Install(cfg))
	update := func(count int32, dry bool) error {
		t.Helper()
		scale, err := api.GetScale(ctx, "demo", metav1.GetOptions{})
		checkAPI(t, err)
		scale.Spec.Replicas = count
		options := metav1.UpdateOptions{}
		if dry {
			options.DryRun = []string{metav1.DryRunAll}
		}
		got, err := api.UpdateScale(ctx, "demo", scale, options)
		if err == nil && (got == nil || got.Spec.Replicas != count || got.Status.Replicas != 2) {
			t.Fatalf("unexpected Scale result for %d replicas (dry run %t)", count, dry)
		}
		return err
	}
	rejected := func(err error) bool {
		return apierrors.IsForbidden(err) && strings.Contains(err.Error(), name) && strings.Contains(err.Error(), "replicas above limit")
	}
	for {
		err := update(6, true)
		if rejected(err) {
			break
		}
		checkAPI(t, err)
		select {
		case <-ctx.Done():
			t.Fatal("no scale admission decision before timeout")
		case <-time.After(50 * time.Millisecond):
		}
	}
	checkAPI(t, update(0, true))
	checkParent(3, original.Generation)
	checkAPI(t, update(5, false))
	checkParent(5, original.Generation+1)
	if err := update(6, false); !rejected(err) {
		t.Fatalf("expected the scale policy to reject the write, got %v", err)
	}
	checkParent(5, original.Generation+1)
}
