//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Explicit discovery and the ordinary client share a single token bucket.
// Construct the mapper from the discovery result so both implementations
// make exactly one group request and four collection requests.
func upstreamLimitedList(t *testing.T, ctx context.Context, cfg *rest.Config, ns string) []core.ConfigMap {
	t.Helper()
	cfg = rest.CopyConfig(cfg)
	cfg.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(4, 2)
	d, err := discovery.NewDiscoveryClientForConfig(cfg)
	checkAPI(t, err)
	resources, err := d.ServerResourcesForGroupVersion("v1")
	checkAPI(t, err)
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{core.SchemeGroupVersion})
	for _, r := range resources.APIResources {
		if r.Kind == "ConfigMap" && r.Namespaced && r.Name == "configmaps" {
			mapper.AddSpecific(core.SchemeGroupVersion.WithKind(r.Kind), core.SchemeGroupVersion.WithResource(r.Name), core.SchemeGroupVersion.WithResource(r.SingularName), meta.RESTScopeNamespace)
		}
	}
	api, err := client.New(cfg, client.Options{Mapper: mapper})
	checkAPI(t, err)
	var items []core.ConfigMap
	var token string
	for {
		var page core.ConfigMapList
		checkAPI(t, api.List(ctx, &page, client.InNamespace(ns), client.Limit(1), client.Continue(token)))
		items = append(items, page.Items...)
		if page.Continue == "" {
			return items
		}
		token = page.Continue
	}
}

func TestKubernetesAPIRateLimit(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := createScopedOperator(t, cfg, "throttle-"+binary, []rbac.PolicyRule{{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"list"}}})
			c.awaitConfigMapAccess(t, "list", "")
			names := []string{"alpha", "bravo", "charlie", "delta"}
			for _, name := range names {
				_, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
				checkAPI(t, err)
			}
			list := "GET /api/v1/namespaces/" + c.ns + "/configmaps"
			var mu sync.Mutex
			var pages []time.Time
			trace, front := proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
				if op == list {
					mu.Lock()
					defer mu.Unlock()
					q := r.URL.Query()
					if q.Get("limit") != "1" || (q.Get("continue") == "") != (len(pages) == 0) {
						t.Errorf("wrong pagination options on page %d", len(pages)+1)
					}
					pages = append(pages, time.Now())
				} else if op != "GET /api/v1" {
					t.Errorf("unexpected rate-limited request %q", op)
				}
				return false
			})
			start := time.Now()
			var result core.ConfigMapList
			if binary == "upstream" {
				result.Items = upstreamLimitedList(t, ctx, front, c.ns)
			} else {
				cmd := c.configured(ctx, binary, "client", "kubeconfig", "list", "v1", "ConfigMap", "--namespace="+c.ns, "--all-pages", "--limit=1", "--api-burst=2", "--api-qps=4", "--http2", "--kubeconfig-server-options")
				data, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("rate-limited list failed: %v %.400s", err, data)
				}
				checkAPI(t, json.Unmarshal(data, &result))
			}
			var got []string
			for _, cm := range result.Items {
				if cm.Namespace != c.ns || cm.UID == "" {
					t.Fatal("missing namespaced identity")
				}
				got = append(got, cm.Name)
			}
			mu.Lock()
			defer mu.Unlock()
			if !slices.Equal(got, names) || len(pages) != 4 || trace.count("GET /api/v1") != 1 {
				t.Fatalf("expected discovery and four ordered pages, got %v over %d pages", got, len(pages))
			}
			for i, at := range pages {
				floor := time.Duration(i) * 250 * time.Millisecond
				if elapsed := at.Sub(start); elapsed < floor-5*time.Millisecond {
					t.Fatalf("page %d received after %v, earlier than %v", i+1, elapsed, floor)
				}
			}
			t.Logf("four pages after discovery in %v", pages[3].Sub(start))
		})
	}
}
