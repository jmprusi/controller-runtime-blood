//go:build envtest

package integration

import (
	"context"
	"fmt"
	"os/exec"
	"slices"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	extclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

// A beta controller wrote its controller reference before the operator
// upgraded to v1. The two versions have the same schema and storage.
func TestKubernetesOwnerVersions(t *testing.T) {
	cfg, _ := startControlPlane(t)
	api, err := extclient.NewForConfig(cfg)
	checkAPI(t, err)
	crds := api.ApiextensionsV1().CustomResourceDefinitions()
	crd, err := crds.Get(t.Context(), "greetings.lab.example", metav1.GetOptions{})
	checkAPI(t, err)
	beta := crd.Spec.Versions[0].DeepCopy()
	beta.Name, beta.Storage = "v1beta1", false
	crd.Spec.Versions = append(crd.Spec.Versions, *beta)
	crd, err = crds.Update(t.Context(), crd, metav1.UpdateOptions{})
	checkAPI(t, err)
	waitForCRD(t, cfg, crd)
	dyn, err := dynamic.NewForConfig(cfg)
	checkAPI(t, err)
	old := dyn.Resource(schema.GroupVersionResource{Group: crd.Spec.Group, Version: beta.Name, Resource: "greetings"})
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "upgrade-"+binary)
			const name, version = "upgrade", "lab.example/v1beta1"
			root, err := old.Namespace(c.ns).Create(ctx, &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": version, "kind": "Greeting",
				"metadata": map[string]any{"name": name, "namespace": c.ns},
				"spec":     map[string]any{"message": "stable"},
			}}, metav1.CreateOptions{})
			checkAPI(t, err)
			stable, err := c.greetings.Get(ctx, name, metav1.GetOptions{})
			checkAPI(t, err)
			if stable.GetAPIVersion() != "lab.example/v1" || root.GetAPIVersion() != version || stable.GetUID() != root.GetUID() {
				t.Fatal("beta and stable served versions must address one object")
			}
			configs := c.admin.CoreV1().ConfigMaps(c.ns)
			ctrl := true
			child, err := configs.Create(ctx, &core.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name: name, Namespace: c.ns, Finalizers: []string{"test.example/hold"},
					OwnerReferences: []metav1.OwnerReference{{APIVersion: version, Kind: root.GetKind(), Name: name, UID: root.GetUID(), Controller: &ctrl}},
				},
				Data: map[string]string{"message": "legacy", "keep": "external"},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = c.runUpstream
			}
			args := []string{"in-cluster", c.ns, "--watch", "--conditions", "--owner-version=" + version}
			if binary != "greeting" {
				args = append([]string{"operator"}, args...)
			}
			p := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.command(ctx, binary, args...) }, upstream)
			defer p.stop(t)
			awaitOperator(t, p, "repair existing beta-owned child", func() (bool, string) {
				live, err := c.greetings.Get(ctx, name, metav1.GetOptions{})
				checkAPI(t, err)
				cm, err := configs.Get(ctx, name, metav1.GetOptions{})
				checkAPI(t, err)
				ref := metav1.GetControllerOf(cm)
				if cm.UID != child.UID || ref == nil || ref.APIVersion != version || ref.UID != root.GetUID() || cm.Data["keep"] != "external" {
					t.Fatalf("replaced child or lost original ownership and external fields: %+v", cm)
				}
				ready, _, _ := unstructured.NestedBool(live.Object, "status", "ready")
				return cm.Data["message"] == "stable" && ready && slices.Contains(live.GetFinalizers(), upstreamFinalizer),
					fmt.Sprintf("child=%v status=%v", cm.Data, live.Object["status"])
			})
			checkAPI(t, old.Namespace(c.ns).Delete(ctx, name, metav1.DeleteOptions{}))
			awaitOperator(t, p, "hold deletion until child is gone", func() (bool, string) {
				cm, err := configs.Get(ctx, name, metav1.GetOptions{})
				checkAPI(t, err)
				live, err := c.greetings.Get(ctx, name, metav1.GetOptions{})
				checkAPI(t, err)
				if cm.DeletionTimestamp == nil {
					return false, "still waiting for the controller to delete its child"
				}
				if !slices.Contains(live.GetFinalizers(), upstreamFinalizer) || live.GetDeletionTimestamp() == nil || cm.UID != child.UID {
					t.Fatal("released protection before child deletion")
				}
				cm.Finalizers = nil
				_, err = configs.Update(ctx, cm, metav1.UpdateOptions{})
				checkAPI(t, err)
				return true, ""
			})
			awaitOperator(t, p, "release finalizer after cleanup", func() (bool, string) {
				_, e1 := configs.Get(ctx, name, metav1.GetOptions{})
				_, e2 := c.greetings.Get(ctx, name, metav1.GetOptions{})
				return apierrors.IsNotFound(e1) && apierrors.IsNotFound(e2), fmt.Sprintf("child=%v root=%v", e1, e2)
			})
		})
	}
}
