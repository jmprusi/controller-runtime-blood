//go:build envtest

package integration

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

func runUpstreamObjectQueue(ctx context.Context, cfg *rest.Config, ns string) error {
	mgr, err := newSourceManager(cfg, ns)
	if err != nil {
		return err
	}
	for _, name := range []string{"recent", "normal"} {
		opts := controller.Options{SkipNameValidation: new(true), MaxConcurrentReconciles: 1}
		if name == "recent" {
			opts = primaryQueueOptions(&recentObjects{})
		}
		events := source.Func(func(_ context.Context, q standardQueue) error {
			enqueueObjects(ns, q)
			return nil
		})
		err = builder.ControllerManagedBy(mgr).Named(name).WithOptions(opts).For(&core.ConfigMap{}).WatchesRawSource(events).
			Complete(reconcile.Func(func(ctx context.Context, k reconcile.Request) (reconcile.Result, error) {
				if k.Namespace != ns {
					return reconcile.Result{}, fmt.Errorf("wrong queue namespace: %s", k)
				}
				key := client.ObjectKey{Namespace: ns, Name: name + "-" + k.Name}
				return reconcile.Result{}, client.IgnoreNotFound(mgr.GetAPIReader().Get(ctx, key, &core.ConfigMap{}))
			}))
		if err != nil {
			return err
		}
	}
	return mgr.Start(ctx)
}

// Compare application order and the default queue on two registrations
// sharing one informer. The external source enqueues a, b, a, c before
// dispatch. Touch moves the second a to the top of the application's stack.
func TestKubernetesObjectQueue(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "ready-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"watch", "get", "list"}},
			})
			roots := "/api/v1/namespaces/" + c.ns + "/configmaps"
			var mu sync.Mutex
			got := map[string][]string{}
			var failed atomic.Bool
			trace, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
				if name, ok := strings.CutPrefix(op, "GET "+roots+"/"); ok {
					group, key, _ := strings.Cut(name, "-")
					mu.Lock()
					got[group] = append(got[group], key)
					mu.Unlock()
					r.Header.Set("Accept-Encoding", "identity")
				}
				return false
			}, func(r *http.Response) {
				if r.Request.URL.Path == roots+"/recent-b" && failed.CompareAndSwap(false, true) {
					failQueuedRead(r)
				}
			})
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return runUpstreamObjectQueue(ctx, front, c.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := c.configured(ctx, binary, "--object-queue")
				cmd.Stdin = strings.NewReader(c.ns)
				return cmd
			}, upstream)
			defer run.stop(t)
			expect, seen, counts := requestChecks(t, run, trace, roots)
			expect("normal-a", "normal-b", "normal-c", "recent-c", "recent-a", "recent-b", "recent-b")
			_, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "follow", Labels: map[string]string{"watched": "yes"}},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			expect("normal-follow", "recent-follow")
			run.stop(t)
			want := map[string][]string{"normal": {"a", "b", "c", "follow"}, "recent": {"c", "a", "b", "b", "follow"}}
			mu.Lock()
			defer mu.Unlock()
			if !reflect.DeepEqual(got, want) || !failed.Load() || !maps.Equal(seen(), counts) || trace.count("WATCH "+roots) != 1 {
				t.Fatalf("got dispatch %v, want %v on a single shared watch", got, want)
			}
		})
	}
}
