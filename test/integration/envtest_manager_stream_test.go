//go:build envtest

package integration

import (
	"testing"

	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

// The ordinary paginated LIST is forbidden for both kinds. The existing
// Greeting and initially empty ConfigMap feed must each synchronize via
// watch-list, then drive the same lifecycle as the standard manager.
func TestKubernetesManagerStreaming(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		t.Run(binary, func(t *testing.T) {
			c := provisionScopedOperator(t, cfg, "stream-manager-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{"lab.example"}, Resources: []string{"greetings"}, Verbs: []string{"get", "watch", "patch"}},
				{APIGroups: []string{"lab.example"}, Resources: []string{"greetings/status"}, Verbs: []string{"get", "patch"}},
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "watch", "create", "patch", "delete"}},
			})
			worker, err := dynamic.NewForConfig(c.cfg)
			checkAPI(t, err)
			for _, gvr := range []schema.GroupVersionResource{
				{Group: "lab.example", Version: "v1", Resource: "greetings"},
				{Version: "v1", Resource: "configmaps"},
			} {
				_, err = worker.Resource(gvr).Namespace(c.ns).List(t.Context(), metav1.ListOptions{})
				if !apierrors.IsForbidden(err) {
					t.Fatalf("LIST unexpectedly available for %s: %v", gvr, err)
				}
			}
			if binary == "upstream" {
				c.testOperator(t, binary, c.runUpstream)
			} else {
				c.testOperator(t, binary, nil, "--watch-list", "--list-page-size=1")
			}
		})
	}
}
