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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Observe the effective resync intervals handed to client-go. In particular,
// a nil ByObject.Namespaces inherits configured default namespace entries,
// whereas an explicit empty map opts out of namespace partitioning entirely.
// No informer needs to start or wait for a long-period notification here.
func TestKubernetesCacheSyncPolicyDefaults(t *testing.T) {
	cfg, _ := startControlPlane(t)
	off, local, kind, global := time.Duration(0), 2*time.Minute, 5*time.Minute, 12*time.Minute
	defaults := map[string]cache.Config{"one": {SyncPeriod: &local}, "two": {}}
	for _, tc := range []struct {
		name       string
		global     *time.Duration
		namespaces map[string]cache.Config
		object     cache.ByObject
		want       []time.Duration
	}{
		{"upstream-default", nil, nil, cache.ByObject{}, []time.Duration{10 * time.Hour}},
		{"cache", &global, nil, cache.ByObject{}, []time.Duration{global}},
		{"nil-inherits", &global, defaults, cache.ByObject{SyncPeriod: &kind}, []time.Duration{local, kind}},
		{"empty-bypasses", &global, defaults, cache.ByObject{SyncPeriod: &kind, Namespaces: map[string]cache.Config{}}, []time.Duration{kind}},
		{"explicit-fallback", &global, defaults, cache.ByObject{Namespaces: map[string]cache.Config{"one": {}, "two": {}}}, []time.Duration{local, global}},
		{"explicit-override", &global, defaults, cache.ByObject{SyncPeriod: &kind, Namespaces: map[string]cache.Config{"one": {}, "two": {SyncPeriod: &off}}}, []time.Duration{off, kind}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got []time.Duration
			opts := cache.Options{
				SyncPeriod: tc.global, DefaultNamespaces: tc.namespaces,
				ByObject: map[client.Object]cache.ByObject{&core.ConfigMap{}: tc.object},
				NewInformer: func(lw toolscache.ListerWatcher, obj runtime.Object, period time.Duration, indexes toolscache.Indexers) toolscache.SharedIndexInformer {
					got = append(got, period)
					return listFirstInformer(lw, obj, period, indexes)
				},
			}
			c, err := cache.New(cfg, opts)
			checkAPI(t, err)
			_, err = c.GetInformer(t.Context(), &core.ConfigMap{}, cache.BlockUntilSynced(false))
			checkAPI(t, err)
			// Map traversal order is unspecified. The nonzero bands are disjoint.
			slices.Sort(got)
			if len(got) != len(tc.want) {
				t.Fatalf("informer periods %v, want one per %v", got, tc.want)
			}
			for i, base := range tc.want {
				if base == 0 && got[i] != 0 || base != 0 && (got[i] < base*9/10 || got[i] >= base*11/10) {
					t.Fatalf("informer periods %v outside jitter bands for %v", got, tc.want)
				}
			}
		})
	}
}

// Four quiet objects distinguish namespace, kind and per-kind namespace
// overrides from the cache default. Every reconciliation performs a GET.
// A resync must not touch the collection or restart a watch.
func TestKubernetesCacheSyncPolicy(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			left, right := pairedNamespaces(t, cfg, "-clock-"+binary)
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			for _, ns := range []*testCluster{left, right} {
				_, err := ns.admin.CoreV1().ConfigMaps(ns.ns).Create(ctx, &core.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: "quiet"},
				}, metav1.CreateOptions{})
				checkAPI(t, err)
				g := upstreamGreeting()
				g.SetName("quiet")
				g.SetNamespace(ns.ns)
				g.Object["spec"] = map[string]any{"message": "quiet"}
				_, err = ns.greetings.Create(ctx, g, metav1.CreateOptions{})
				checkAPI(t, err)
			}
			trace, front := proxyKubeconfigIntercept(t, left, true, nil)
			off, tick := time.Duration(0), 1500*time.Millisecond
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error {
					return upstreamCacheReaders(ctx, front, cache.Options{
						NewInformer: listFirstInformer, SyncPeriod: &tick,
						DefaultNamespaces: map[string]cache.Config{left.ns: {SyncPeriod: &off}, right.ns: {}},
						ByObject: map[client.Object]cache.ByObject{
							&core.ConfigMap{}: {SyncPeriod: &off, Namespaces: map[string]cache.Config{
								left.ns: {SyncPeriod: &tick}, right.ns: {},
							}},
						},
					})
				}
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				scope := left.ns + "+" + right.ns
				return left.configured(ctx, binary, "manager", "kubeconfig", "--watch", "--cache", "--share-informers", "--kubeconfig-server-options", "--http2",
					"--controller=maps,v1,ConfigMap,"+scope+",requests",
					"--controller=roots,lab.example/v1,Greeting,"+scope+",requests",
					"--cache-sync-period-ms=1500",
					"--cache-sync-period-ms="+left.ns+",0",
					"--cache-sync-period-ms=v1,ConfigMap,0",
					"--cache-sync-period-ms=v1,ConfigMap,"+left.ns+",1500",
					"--cache-sync-period-ms=v1,ConfigMap,"+right.ns+",inherit")
			}, upstream)
			defer run.stop(t)
			feeds := map[string]bool{
				"/api/v1/namespaces/" + left.ns + "/configmaps":              true,
				"/api/v1/namespaces/" + right.ns + "/configmaps":             false,
				"/apis/lab.example/v1/namespaces/" + left.ns + "/greetings":  false,
				"/apis/lab.example/v1/namespaces/" + right.ns + "/greetings": true,
			}
			awaitOperator(t, run, "two quiet cache resyncs on the selected scopes", func() (bool, string) {
				for path, periodic := range feeds {
					n := trace.count("ok GET " + path + "/quiet")
					if n < 1 || periodic && n < 3 {
						return false, fmt.Sprintf("GET %s/quiet observed %d, periodic=%v", path, n, periodic)
					}
				}
				return true, ""
			})
			run.stop(t)
			for path, periodic := range feeds {
				reads := trace.count("GET " + path + "/quiet")
				if (!periodic && reads != 1) || (periodic && reads < 3) {
					t.Errorf("%s reads=%d, periodic=%v", path, reads, periodic)
				}
				for _, verb := range []string{"GET ", "WATCH "} {
					if n := trace.count(verb + path); n != 1 {
						t.Errorf("%s%s occurred %d times, want one", verb, path, n)
					}
				}
			}
		})
	}
}
