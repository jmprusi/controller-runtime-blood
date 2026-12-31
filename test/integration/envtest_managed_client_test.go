//go:build envtest

package integration

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Real RBAC permits patching both ConfigMaps. A missing dry-run default
// would be visible in the stored value and in the object's resourceVersion.
func TestKubernetesManagedClientFactory(t *testing.T) {
	config, _ := startControlPlane(t)
	for _, host := range []string{"upstream", "bloodclient"} {
		t.Run(host, func(t *testing.T) {
			c := createScopedOperator(t, config, "managed-"+host, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "patch"}},
			})
			c.awaitConfigMapAccess(t, "list", "")
			c.awaitConfigMapAccess(t, "patch", "first")
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			store := c.admin.CoreV1().ConfigMaps(c.ns)
			original := map[string]string{}
			for _, name := range []string{"first", "second"} {
				cm, err := store.Create(ctx, &core.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.ns},
					Data:       map[string]string{"value": "original"},
				}, metav1.CreateOptions{})
				checkAPI(t, err)
				original[name] = cm.ResourceVersion
			}
			var mu sync.Mutex
			calls := []string{}
			collection := "/api/v1/namespaces/" + c.ns + "/configmaps"
			_, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
				if !strings.Contains(op, "/configmaps") {
					return false
				}
				q := r.URL.Query()
				call := strings.Replace(op, collection, "configmaps", 1)
				if r.Method == "PATCH" {
					call += fmt.Sprintf(" %s %s", q.Get("dryRun"), q.Get("fieldManager"))
				} else if q.Has("dryRun") || q.Has("fieldManager") {
					t.Errorf("options leaked onto read: %s %s", op, q)
				}
				mu.Lock()
				calls = append(calls, call)
				mu.Unlock()
				return false
			}, nil)
			if host == "upstream" {
				upstreamManagedClient(t, front, c.ns)
			} else {
				cmd := c.configured(ctx, host, "--managed-client")
				cmd.Stdin = strings.NewReader(c.ns)
				if data, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("managed worker: %v %s", err, data)
				}
			}
			for name, rv := range original {
				cm, err := store.Get(ctx, name, metav1.GetOptions{})
				checkAPI(t, err)
				if cm.ResourceVersion != rv || cm.Data["value"] != "original" {
					t.Fatalf("dry run wrote %s: rv %s → %s", name, rv, cm.ResourceVersion)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			slices.Sort(calls)
			if !slices.Equal(calls, []string{"GET configmaps", "GET configmaps/first", "GET configmaps/second", "PATCH configmaps/first All managed operator", "PATCH configmaps/second All explicit"}) {
				t.Fatalf("requests %q", calls)
			}
		})
	}
}
