//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type cacheLimitQuery struct {
	scope, team, role string
	limit             int64
}

func cachedConfigMaps(t *testing.T, ctx context.Context, cfg *rest.Config, names ...string) (cache.Cache, func()) {
	t.Helper()
	scopes := make(map[string]cache.Config, len(names))
	for _, ns := range names {
		scopes[ns] = cache.Config{}
	}
	reader, err := cache.New(cfg, cache.Options{
		DefaultNamespaces: scopes,
		NewInformer:       listFirstInformer, ReaderFailOnMissingInformer: true,
	})
	checkAPI(t, err)
	checkAPI(t, reader.IndexField(ctx, &core.ConfigMap{}, "data.role", func(obj client.Object) []string {
		return []string{obj.(*core.ConfigMap).Data["role"]}
	}))
	ctx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- reader.Start(ctx) }()
	join := func() {
		stop()
		if err := <-done; err != nil {
			t.Errorf("stopping cache: %v", err)
		}
	}
	if !reader.WaitForCacheSync(ctx) {
		join()
		t.Fatal("ConfigMap caches never synchronized")
	}
	return reader, join
}

func cacheQueryProxy(t *testing.T, left, right *testCluster) (*rest.Config, func()) {
	t.Helper()
	collection := func(ns string) string { return "/api/v1/namespaces/" + ns + "/configmaps" }
	trace, front := proxyKubeconfigIntercept(t, left, true, func(r *http.Request, op string) bool {
		switch op {
		case "GET /api", "GET /apis", "GET /api/v1":
			return false
		case "GET " + collection(left.ns), "GET " + collection(right.ns), "WATCH " + collection(left.ns), "WATCH " + collection(right.ns):
			q := r.URL.Query()
			if q.Get("fieldSelector") != "" || q.Get("labelSelector") != "" || q.Get("continue") != "" {
				t.Errorf("local cache filter leaked to feed %s", op)
			}
			if s := q.Get("limit"); s != "" && s != "500" {
				t.Errorf("local limit %q leaked to feed %s", s, op)
			}
		default:
			t.Errorf("unexpected API call %s", op)
			return true
		}
		return false
	})
	return front, func() {
		t.Helper()
		for _, ns := range []string{left.ns, right.ns} {
			// The cache can stop immediately after initial sync, before
			// the follow-on watch completes its handshake.
			path := collection(ns)
			if trace.count("GET "+path) != 1 || trace.count("WATCH "+path) > 1 {
				t.Fatalf("expected a single snapshot with no re-list for %s", ns)
			}
		}
	}
}

func upstreamCacheLimit(t *testing.T, ctx context.Context, cfg *rest.Config, left, right string, queries []cacheLimitQuery) [][]string {
	t.Helper()
	reader, join := cachedConfigMaps(t, ctx, cfg, left, right)
	defer join()
	var rows [][]string
	for _, q := range queries {
		opts := []client.ListOption{client.Limit(q.limit)}
		if q.scope != "" {
			opts = append(opts, client.InNamespace(q.scope))
		}
		if q.team != "" {
			opts = append(opts, client.MatchingLabels{"team": q.team})
		}
		if q.role != "" {
			opts = append(opts, client.MatchingFields{"data.role": q.role})
		}
		var result core.ConfigMapList
		checkAPI(t, reader.List(ctx, &result, opts...))
		names := make([]string, 0, len(result.Items))
		for _, cm := range result.Items {
			names = append(names, cm.Namespace+"/"+cm.Name)
		}
		rows = append(rows, names)
	}
	if err := reader.List(ctx, &core.ConfigMapList{}, client.InNamespace("default"), client.Limit(1)); err == nil {
		t.Fatal("cache allowed a namespace outside the registration")
	}
	return rows
}

// A cache limit applies after matching and across the whole selection. The
// underlying index and namespace maps have no stable iteration order. Check
// cardinality, membership and uniqueness without requiring a specific prefix.
func TestKubernetesCacheLimit(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			left, right := pairedNamespaces(t, cfg, "-limit-"+binary)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var objects []core.ConfigMap
			for _, ns := range []string{left.ns, right.ns} {
				maps := left.admin.CoreV1().ConfigMaps(ns)
				for _, row := range []struct{ name, team, role string }{
					{"a-red", "red", "worker"},
					{"b-other", "blue", "reader"},
					{"c-match", "blue", "worker"},
					{"d-match", "blue", "worker"},
				} {
					_, err := maps.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: row.name, Labels: map[string]string{"team": row.team}}, Data: map[string]string{"role": row.role}}, metav1.CreateOptions{})
					checkAPI(t, err)
				}
				// Include any default objects from the disposable control plane.
				items, err := maps.List(ctx, metav1.ListOptions{})
				checkAPI(t, err)
				objects = append(objects, items.Items...)
			}
			queries := []cacheLimitQuery{
				{},
				{limit: 1},
				{team: "blue", role: "worker", limit: 3},
				{team: "blue", role: "worker"},
				{scope: left.ns, team: "blue", role: "worker", limit: 1},
				{scope: right.ns, team: "blue", role: "worker", limit: math.MaxInt64},
				{team: "absent", limit: 1},
				{role: "worker", limit: 2},
			}
			front, checkReads := cacheQueryProxy(t, left, right)
			var rows [][]string
			if binary == "upstream" {
				rows = upstreamCacheLimit(t, ctx, front, left.ns, right.ns, queries)
			} else {
				cmd := left.configured(ctx, binary, "--cache-limit")
				cmd.Stdin = strings.NewReader(left.ns + "+" + right.ns)
				data, err := cmd.Output()
				checkAPI(t, err)
				checkAPI(t, json.Unmarshal(data, &rows))
			}
			if len(rows) != len(queries) {
				t.Fatalf("got %d lists, want %d", len(rows), len(queries))
			}
			for i, q := range queries {
				matches := map[string]bool{}
				for _, cm := range objects {
					if q.scope != "" && q.scope != cm.Namespace || q.team != "" && q.team != cm.Labels["team"] || q.role != "" && q.role != cm.Data["role"] {
						continue
					}
					matches[cm.Namespace+"/"+cm.Name] = true
				}
				want := int64(len(matches))
				if q.limit > 0 && q.limit < want {
					want = q.limit
				}
				if rows[i] == nil || int64(len(rows[i])) != want {
					t.Fatalf("query %+v: expected %d matches, got %v", q, want, rows[i])
				}
				for _, key := range rows[i] {
					if !matches[key] {
						t.Fatalf("query %+v: unexpected or duplicate key %q", q, key)
					}
					delete(matches, key)
				}
			}
			checkReads()
		})
	}
}
