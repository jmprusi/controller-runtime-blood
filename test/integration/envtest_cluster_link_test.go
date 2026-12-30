//go:build envtest

package integration

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

func upstreamClusterLink(ctx context.Context, home, remote *rest.Config, ns string) error {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return err
	}
	scope := func() cache.Options { return cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}} }
	mgr, err := manager.New(home, manager.Options{
		Scheme: scheme, Cache: scope(), Metrics: metrics.Options{BindAddress: "0"}, HealthProbeBindAddress: "0",
		LeaderElection: true, LeaderElectionID: "sync", LeaderElectionNamespace: ns, LeaderElectionReleaseOnCancel: true,
		LeaseDuration: new(30 * time.Second), RenewDeadline: new(15 * time.Second), RetryPeriod: new(time.Second),
	})
	if err != nil {
		return err
	}
	target, err := cluster.New(remote, func(opts *cluster.Options) { opts.Scheme = scheme; opts.Cache = scope() })
	if err != nil {
		return err
	}
	if err = mgr.Add(target); err != nil {
		return err
	}
	fromRemote := source.Kind(target.GetCache(), &core.ConfigMap{}, &handler.TypedEnqueueRequestForObject[*core.ConfigMap]{})
	err = builder.ControllerManagedBy(mgr).Named("replicate").For(&core.ConfigMap{}).
		WatchesRawSource(fromRemote).WithOptions(controller.Options{SkipNameValidation: new(true)}).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			var src, dst core.ConfigMap
			if err := mgr.GetClient().Get(ctx, req.NamespacedName, &src); err != nil {
				return reconcile.Result{}, client.IgnoreNotFound(err)
			}
			api := target.GetClient()
			if err := api.Get(ctx, req.NamespacedName, &dst); err != nil {
				return reconcile.Result{}, client.IgnoreNotFound(err)
			}
			if src.UID == dst.UID || src.Data["message"] == "" {
				return reconcile.Result{}, fmt.Errorf("wrong cluster snapshot")
			}
			if src.Data["message"] == dst.Data["message"] {
				return reconcile.Result{}, nil
			}
			before := dst.DeepCopy()
			dst.Data["message"] = src.Data["message"]
			return reconcile.Result{}, api.Patch(ctx, &dst, upstreamPatch(before))
		}))
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

// Same namespace, kind and name on two unrelated API servers. Neither
// operator identity has permission to GET ConfigMaps. Only the target may
// patch the replica, and only the home cluster can hold the election Lease.
func TestKubernetesClusterLink(t *testing.T) {
	first, _ := startControlPlane(t)
	second, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 38*time.Second)
			defer cancel()
			ns := "pair-" + binary
			reads := rbac.PolicyRule{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"list", "watch"}}
			home := provisionScopedOperator(t, first, ns, []rbac.PolicyRule{reads,
				{APIGroups: []string{"coordination.k8s.io"}, Resources: []string{"leases"}, Verbs: []string{"get", "create", "update", "patch"}},
				{APIGroups: []string{"", "events.k8s.io"}, Resources: []string{"events"}, Verbs: []string{"create", "patch", "update"}},
			})
			target := provisionScopedOperator(t, second, ns, []rbac.PolicyRule{reads,
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{"settings"}, Verbs: []string{"patch"}},
			})
			const name = "settings"
			primary, replica := home.admin.CoreV1().ConfigMaps(ns), target.admin.CoreV1().ConfigMaps(ns)
			src, err := primary.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}, Data: map[string]string{"message": "first", "private": "local"}}, metav1.CreateOptions{})
			checkAPI(t, err)
			dst, err := replica.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}, Data: map[string]string{"message": "unset", "private": "remote"}}, metav1.CreateOptions{})
			checkAPI(t, err)
			root := "/api/v1/namespaces/" + ns + "/configmaps"
			item := root + "/" + name
			var injected, conflict atomic.Bool
			localTrace, localAPI := proxyKubeconfigHooks(t, home, true, nil, nil)
			peerTrace, peerAPI := proxyKubeconfigHooks(t, target, true, func(_ *http.Request, op string) bool {
				if op == "PATCH "+item && injected.CompareAndSwap(false, true) {
					_, err := replica.Patch(ctx, name, types.MergePatchType, []byte(`{"data":{"other":"preserve"}}`), metav1.PatchOptions{})
					if err != nil {
						t.Errorf("concurrent update failed: %v", err)
					}
				}
				return false
			}, func(r *http.Response) {
				if r.Request.Method == "PATCH" && r.Request.URL.Path == item && r.StatusCode == 409 {
					conflict.Store(true)
				}
			})
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return upstreamClusterLink(ctx, localAPI, peerAPI, ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := home.configured(ctx, binary, "--cluster-link")
				cmd.Stdin = strings.NewReader(ns + "\n" + filepath.Join(target.dir, "operator.yaml"))
				return cmd
			}, upstream)
			defer run.stop(t)
			expect := func(message string) {
				t.Helper()
				awaitOperator(t, run, "replicate "+message, func() (bool, string) {
					obj, err := replica.Get(ctx, name, metav1.GetOptions{})
					checkAPI(t, err)
					ok := obj.UID == dst.UID && obj.Data["private"] == "remote" && obj.Data["other"] == "preserve" && obj.Data["message"] == message
					return ok, fmt.Sprintf("target fields %v, patches %d", obj.Data, peerTrace.count("PATCH "+item))
				})
			}
			expect("first")
			if !conflict.Load() {
				t.Fatal("first stale merge patch should have failed with 409")
			}
			_, err = primary.Patch(ctx, name, types.MergePatchType, []byte(`{"data":{"message":"second"}}`), metav1.PatchOptions{})
			checkAPI(t, err)
			expect("second")
			_, err = replica.Patch(ctx, name, types.MergePatchType, []byte(`{"data":{"message":"drift"}}`), metav1.PatchOptions{})
			checkAPI(t, err)
			expect("second")
			current, err := primary.Get(ctx, name, metav1.GetOptions{})
			checkAPI(t, err)
			if current.UID != src.UID || current.Data["private"] != "local" || current.Data["message"] != "second" {
				t.Fatal("source object changed during target repair")
			}
			run.stop(t)
			// The leader elector publishes its last Event asynchronously.
			// Let the recorder drain before the test proxy closes its sockets.
			if upstream != nil {
				path := "/api/v1/namespaces/" + ns + "/events"
				deadline := time.NewTimer(3 * time.Second)
				defer deadline.Stop()
				for localTrace.count("ok POST "+path)+localTrace.count("ok PATCH "+path) < 2 {
					select {
					case <-time.After(10 * time.Millisecond):
					case <-deadline.C:
						t.Fatalf("unfinished election notifications, got %d event posts", localTrace.count("ok POST "+path))
					}
				}
			}
			final, err := home.admin.CoordinationV1().Leases(ns).Get(ctx, "sync", metav1.GetOptions{})
			checkAPI(t, err)
			if final.Spec.HolderIdentity == nil || *final.Spec.HolderIdentity != "" || final.Spec.LeaseDurationSeconds == nil || *final.Spec.LeaseDurationSeconds != 1 {
				t.Fatal("home cluster election was not released")
			}
			if localTrace.count("WATCH "+root) != 1 || peerTrace.count("WATCH "+root) != 1 || localTrace.count("GET "+item) != 0 ||
				peerTrace.count("GET "+item) != 0 || localTrace.count("PATCH "+item) != 0 || peerTrace.count("ok PATCH "+item) != 3 {
				t.Fatalf("unexpected cross-cluster reads, watch isolation or write count (%d successful target patches)", peerTrace.count("ok PATCH "+item))
			}
		})
	}
}
