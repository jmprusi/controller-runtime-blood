//go:build envtest

package integration

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func runUpstreamProvider(ctx context.Context, cfg *rest.Config, ns string) error {
	api, err := coreclient.NewForConfig(cfg)
	if err != nil {
		return err
	}
	store := &liveAnnotationLock{maps: api.ConfigMaps(ns), namespace: ns, name: "election", identity: "worker"}
	mgr, err := providerManager(cfg, ns, store.name, store, 30*time.Second, 15*time.Second, nil)
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

func providerManager(cfg *rest.Config, ns, id string, store resourcelock.Interface, ttl, renew time.Duration, afterRead func()) (manager.Manager, error) {
	mgr, err := manager.New(cfg, manager.Options{
		LeaderElection: true, LeaderElectionID: id, LeaderElectionNamespace: ns,
		LeaderElectionResourceLockInterface: store, LeaderElectionReleaseOnCancel: true,
		LeaseDuration: &ttl, RenewDeadline: &renew, RetryPeriod: new(time.Second),
		Metrics: metrics.Options{BindAddress: "0"}, HealthProbeBindAddress: "0",
		Cache: cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}},
			ByObject: map[client.Object]cache.ByObject{&core.ConfigMap{}: {Label: labels.SelectorFromSet(labels.Set{"watched": "yes"})}}},
	})
	if err != nil {
		return nil, err
	}
	err = builder.ControllerManagedBy(mgr).Named("provider").For(&core.ConfigMap{}).
		WithOptions(controller.Options{SkipNameValidation: new(true)}).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			err := mgr.GetAPIReader().Get(ctx, req.NamespacedName, &core.ConfigMap{})
			if err == nil && afterRead != nil {
				afterRead()
			}
			return reconcile.Result{}, err
		}))
	return mgr, err
}

// Exercise the public provider interface on both runtimes. An external
// writer changes the lock immediately before the first CAS. The real API
// server must reject that request and no reconciliation can start until
// the provider obtains a fresh revision and successfully takes ownership.
func TestKubernetesLockProvider(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "provider-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"list", "watch", "get", "patch", "create"}},
			})
			maps := c.admin.CoreV1().ConfigMaps(c.ns)
			peer := &liveAnnotationLock{maps: maps, namespace: c.ns, name: "election", identity: "peer"}
			now := metav1.Now()
			held := resourcelock.LeaderElectionRecord{HolderIdentity: "peer", LeaderTransitions: 7, LeaseDurationSeconds: 30, AcquireTime: now, RenewTime: now}
			checkAPI(t, peer.Create(ctx, held))
			_, err := maps.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "witness", Labels: map[string]string{"watched": "yes"}}}, metav1.CreateOptions{})
			checkAPI(t, err)
			roots := "/api/v1/namespaces/" + c.ns + "/configmaps"
			lock := roots + "/election"
			witness := "GET " + roots + "/witness"
			var injected, conflict, acquired, early atomic.Bool
			trace, front := proxyKubeconfigHooks(t, c, true, func(_ *http.Request, op string) bool {
				if op == witness && !acquired.Load() {
					early.Store(true)
				}
				if op == "PATCH "+lock && injected.CompareAndSwap(false, true) {
					_, err := maps.Patch(ctx, "election", types.MergePatchType, []byte(`{"data":{"other":"retained"}}`), metav1.PatchOptions{})
					if err != nil {
						t.Errorf("concurrent update failed: %v", err)
					}
				}
				return false
			}, func(r *http.Response) {
				if r.Request.Method == "PATCH" && r.Request.URL.Path == lock {
					if r.StatusCode == 409 {
						conflict.Store(true)
					}
					if r.StatusCode == 200 {
						acquired.Store(true)
					}
				}
			})
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return runUpstreamProvider(ctx, front, c.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := c.configured(ctx, binary, "--lock-provider")
				cmd.Stdin = strings.NewReader(c.ns)
				return cmd
			}, upstream)
			defer run.stop(t)
			awaitOperator(t, run, "standby", func() (bool, string) {
				if trace.count(witness) != 0 || trace.count("PATCH "+lock) != 0 {
					t.Fatal("standby wrote or reconciled")
				}
				return trace.count("ok GET "+lock) >= 2, "waiting for second peer observation"
			})
			held.HolderIdentity = ""
			held.LeaseDurationSeconds = 1
			checkAPI(t, peer.Update(ctx, held))
			awaitOperator(t, run, "recover conflict and reconcile", func() (bool, string) {
				return trace.count("ok "+witness) == 1, fmt.Sprintf("reads %d writes %d", trace.count("GET "+lock), trace.count("PATCH "+lock))
			})
			if !conflict.Load() || !acquired.Load() || early.Load() || trace.count("GET "+lock) < 4 {
				t.Fatal("missing conflict, retry or exclusion")
			}
			current, _, err := peer.Get(ctx)
			checkAPI(t, err)
			if current.HolderIdentity != "worker" || current.LeaderTransitions != 8 || current.LeaseDurationSeconds != 30 {
				t.Fatalf("unexpected leader %+v", current)
			}
			run.stop(t)
			stored, err := maps.Get(ctx, "election", metav1.GetOptions{})
			checkAPI(t, err)
			rec, _, err := decodeLiveLock(stored)
			checkAPI(t, err)
			if rec.HolderIdentity != "" || rec.LeaseDurationSeconds != 1 || rec.LeaderTransitions != 8 ||
				stored.Labels["worker"] != "worker" || stored.Data["other"] != "retained" || trace.count(witness) != 1 {
				t.Fatalf("unreleased lock or lost external write: %+v", rec)
			}
		})
	}
}
