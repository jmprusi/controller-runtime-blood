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

	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func runElectionControllers(ctx context.Context, cfg *rest.Config, ns, lock string) error {
	term, deadline, retry := 30*time.Second, 10*time.Second, time.Second
	mgr, err := manager.New(cfg, manager.Options{
		Metrics: metrics.Options{BindAddress: "0"}, HealthProbeBindAddress: "0",
		LeaderElection: true, LeaderElectionID: lock, LeaderElectionNamespace: ns,
		LeaseDuration: &term, RenewDeadline: &deadline, RetryPeriod: &retry,
		Cache: cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
	})
	if err != nil {
		return err
	}
	for _, policy := range []struct {
		name         string
		target       client.Object
		leader, warm bool
	}{
		{"cold", upstreamGreeting(), true, false},
		{"all", &core.ConfigMap{}, false, false},
		{"warm", upstreamGreeting(), true, true},
	} {
		err = builder.ControllerManagedBy(mgr).Named("election-" + policy.name).For(policy.target).
			WithOptions(controller.Options{SkipNameValidation: new(true), NeedLeaderElection: &policy.leader, EnableWarmup: &policy.warm}).
			Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
				obj := policy.target.DeepCopyObject().(client.Object)
				return reconcile.Result{}, client.IgnoreNotFound(mgr.GetAPIReader().Get(ctx, req.NamespacedName, obj))
			}))
		if err != nil {
			return err
		}
	}
	return mgr.Start(ctx)
}

// Cold and warm registrations reference the exact same physical resource.
// On takeover only the warm registration has a tombstone in its queue.
// Both must see the latest live objects without restarting the watch.
func TestKubernetesControllerElection(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 28*time.Second)
			defer cancel()
			const lock = "mixed-election"
			c := provisionOperator(t, cfg, "controller-election-"+binary,
				rbac.PolicyRule{APIGroups: []string{"coordination.k8s.io"}, Resources: []string{"leases"}, Verbs: []string{"create", "get", "patch", "update"}},
				rbac.PolicyRule{APIGroups: []string{"", "events.k8s.io"}, Resources: []string{"events"}, Verbs: []string{"create", "patch", "update"}},
			)
			leases := c.admin.CoordinationV1().Leases(c.ns)
			now := metav1.NewMicroTime(time.Now())
			peer, err := leases.Create(ctx, &coordination.Lease{
				ObjectMeta: metav1.ObjectMeta{Name: lock},
				Spec:       coordination.LeaseSpec{HolderIdentity: new("previous-holder"), LeaseDurationSeconds: new(int32(30)), LeaseTransitions: new(int32(2)), AcquireTime: &now, RenewTime: &now},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			create := func(name string) {
				root := upstreamGreeting()
				root.SetName(name)
				root.SetNamespace(c.ns)
				checkAPI(t, unstructured.SetNestedField(root.Object, name, "spec", "message"))
				_, err := c.greetings.Create(ctx, root, metav1.CreateOptions{})
				checkAPI(t, err)
			}
			configs := c.admin.CoreV1().ConfigMaps(c.ns)
			_, err = configs.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "observer"}}, metav1.CreateOptions{})
			checkAPI(t, err)
			create("retired")
			create("first")
			roots := "/apis/lab.example/v1/namespaces/" + c.ns + "/greetings"
			all := "/api/v1/namespaces/" + c.ns + "/configmaps/observer"
			lease := "/apis/coordination.k8s.io/v1/namespaces/" + c.ns + "/leases/" + lock
			var released atomic.Bool
			trace, front := proxyKubeconfigIntercept(t, c, true, func(_ *http.Request, op string) bool {
				if !released.Load() && strings.HasPrefix(op, "GET "+roots+"/") {
					t.Errorf("leader-only reconciler ran on standby: %s", op)
				}
				return false
			})
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return runElectionControllers(ctx, front, c.ns, lock) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				return c.configured(ctx, binary, "manager", "kubeconfig", "--kubeconfig-server-options", "--http2", "--watch", "--cache", "--share-informers",
					"--controller=cold,lab.example/v1,Greeting,"+c.ns+",requests",
					"--controller=all,v1,ConfigMap,"+c.ns+",requests",
					"--controller=warm,lab.example/v1,Greeting,"+c.ns+",requests",
					"--controller-election=cold,leader", "--controller-election=all,all", "--controller-election=warm,warm",
					"--leader-elect", "--leader-election-id="+lock, "--leader-election-identity="+binary, "--leader-election-namespace="+c.ns,
					"--lease-duration=30", "--renew-deadline=10", "--retry-period=1")
			}, upstream)
			defer run.stop(t)
			awaitOperator(t, run, "controller work and warm sources on standby", func() (bool, string) {
				return trace.count("ok GET "+all) == 1 && trace.count("WATCH "+roots) == 1 && trace.count("ok GET "+lease) > 0,
					fmt.Sprintf("all=%d warm watch=%d lease=%d", trace.count("ok GET "+all), trace.count("WATCH "+roots), trace.count("ok GET "+lease))
			})
			lists := trace.count("GET " + roots)
			checkAPI(t, c.greetings.Delete(ctx, "retired", metav1.DeleteOptions{}))
			create("recent")
			_, err = c.greetings.Patch(ctx, "first", types.MergePatchType, []byte(`{"spec":{"message":"changed"}}`), metav1.PatchOptions{})
			checkAPI(t, err)
			_, err = configs.Patch(ctx, "observer", types.MergePatchType, []byte(`{"data":{"version":"two"}}`), metav1.PatchOptions{})
			checkAPI(t, err)
			prior := trace.count("ok GET " + lease)
			awaitOperator(t, run, "another standby attempt and active all-replica callback", func() (bool, string) {
				return trace.count("ok GET "+lease) > prior && trace.count("ok GET "+all) == 2, "waiting for second observation"
			})
			released.Store(true)
			peer.Spec.HolderIdentity = new("")
			peer.Spec.LeaseDurationSeconds = new(int32(1))
			_, err = leases.Update(ctx, peer, metav1.UpdateOptions{})
			checkAPI(t, err)
			awaitOperator(t, run, "both registrations, one tombstone", func() (bool, string) {
				first, recent, retired := trace.count("ok GET "+roots+"/first"), trace.count("ok GET "+roots+"/recent"), trace.count("missing GET "+roots+"/retired")
				return first >= 2 && recent >= 2 && retired >= 1, fmt.Sprintf("reads first=%d recent=%d retired=%d", first, recent, retired)
			})
			create("after")
			awaitOperator(t, run, "post-takeover fan-out", func() (bool, string) {
				return trace.count("ok GET "+roots+"/after") >= 2, "waiting on post-election GETs"
			})
			run.stop(t)
			for op, want := range map[string]int{"GET " + roots: lists, "WATCH " + roots: 1, "GET " + all: 2,
				"GET " + roots + "/first": 2, "GET " + roots + "/recent": 2, "GET " + roots + "/retired": 1, "GET " + roots + "/after": 2} {
				if got := trace.count(op); got != want {
					t.Errorf("%s count %d want %d", op, got, want)
				}
			}
		})
	}
}
