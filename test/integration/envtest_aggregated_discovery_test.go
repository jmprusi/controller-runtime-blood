//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
)

// Use the same scoped service account for client-go and Blood. Discover the
// whole catalog, then perform lookups and one real GET using those entries.
func TestKubernetesAggregatedDiscovery(t *testing.T) {
	cfg, _ := startControlPlane(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	c := provisionOperator(t, cfg, "aggregated")
	cm, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "observed"}}, metav1.CreateOptions{})
	checkAPI(t, err)
	d, err := discovery.NewDiscoveryClientForConfig(c.cfg)
	checkAPI(t, err)
	_, current, stale, err := d.GroupsAndMaybeResources()
	checkAPI(t, err)
	if len(current) < 3 || len(stale) != 0 {
		t.Fatalf("expected complete v2 discovery, got current=%d stale=%d", len(current), len(stale))
	}
	want := []string{}
	for gv := range maps.Keys(current) {
		want = append(want, gv.String())
	}
	slices.Sort(want)
	t.Run("bloodclient", func(t *testing.T) {
		trace, _ := proxyKubeconfigProtocol(t, c, true)
		cmd := c.configured(ctx, "bloodclient", "--aggregate")
		cmd.Stdin = strings.NewReader(c.ns)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("native aggregated lookup: %v %s", err, out)
		}
		var got struct {
			Current, Stale                  []string
			Core, Deployment, Greeting, UID string
		}
		checkAPI(t, json.Unmarshal(out, &got))
		slices.Sort(got.Current)
		if !slices.Equal(got.Current, want) || len(got.Stale) != 0 || got.Core != "ConfigMap" || got.Deployment != "deployments" || got.Greeting != "greetings" || got.UID != string(cm.UID) {
			t.Fatalf("unexpected discovery or object, got %+v want versions=%v", got, want)
		}
		allowed := map[string]bool{"GET /api": true, "GET /apis": true, "GET /api/v1/namespaces/" + c.ns + "/configmaps/observed": true}
		trace.Lock()
		defer trace.Unlock()
		for path := range allowed {
			if trace.counts[path] != 1 || trace.counts["ok "+path] != 1 {
				t.Errorf("missing or repeated operation %s: %v", path, trace.counts)
			}
		}
		for path := range trace.counts {
			if !allowed[strings.TrimPrefix(path, "ok ")] {
				t.Errorf("unexpected follow-up discovery: %s", path)
			}
		}
	})
}
