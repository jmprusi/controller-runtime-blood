//go:build envtest

package integration

import (
	"context"
	"fmt"
	"maps"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

type liveFanoutEvent struct {
	Enabled bool
	Keys    []string
}

type fanoutContextKey struct{}
type fanoutGroupKey struct{}
type fanoutGroup struct {
	Namespace string
	Sequence  uint64
}

func newSourceManager(cfg *rest.Config, ns string) (manager.Manager, error) {
	var next atomic.Uint64
	return manager.New(cfg, manager.Options{
		HealthProbeBindAddress: "0", Metrics: metrics.Options{BindAddress: "0"},
		BaseContext: func() context.Context {
			base := context.WithValue(context.Background(), fanoutContextKey{}, ns)
			return context.WithValue(base, fanoutGroupKey{}, fanoutGroup{Namespace: ns, Sequence: next.Add(1)})
		},
		Cache: cache.Options{
			DefaultNamespaces: map[string]cache.Config{ns: {}},
			ByObject: map[client.Object]cache.ByObject{
				&core.ConfigMap{}: {Label: labels.SelectorFromSet(labels.Set{"watched": "yes"})},
			},
		},
	})
}

// Start one typed channel twice, once for each controller's independent
// queue. Upstream broadcasts only to attached subscribers, so wait for both
// Start calls before publishing the finite input. Each request is observable
// by an uncached read. No response data is needed from these missing objects.
func runUpstreamChannel(ctx context.Context, cfg *rest.Config, ns string) error {
	mgr, err := newSourceManager(cfg, ns)
	if err != nil {
		return err
	}
	// The application receives one context per startup group. Do not rely
	// on the order in which the manager initializes those groups.
	var leader, replica atomic.Uint64
	check := func(ctx context.Context, allReplicas bool) error {
		if ctx.Value(fanoutContextKey{}) != ns {
			return fmt.Errorf("missing manager namespace")
		}
		group, ok := ctx.Value(fanoutGroupKey{}).(fanoutGroup)
		if !ok || group.Namespace != ns || group.Sequence == 0 {
			return fmt.Errorf("missing typed manager context")
		}
		current, other := &leader, &replica
		if allReplicas {
			current, other = other, current
		}
		current.CompareAndSwap(0, group.Sequence)
		if current.Load() != group.Sequence || other.Load() == group.Sequence {
			return fmt.Errorf("inconsistent manager group context")
		}
		return nil
	}
	read := func(ctx context.Context, key string) error {
		if err := check(ctx, key == "replica"); err != nil {
			return err
		}
		err := mgr.GetAPIReader().Get(ctx, client.ObjectKey{Namespace: ns, Name: key}, &core.ConfigMap{})
		return client.IgnoreNotFound(err)
	}
	for _, task := range []struct {
		name   string
		leader bool
	}{{"replica", false}, {"leader", true}} {
		if err := mgr.Add(liveManagerTask{leader: task.leader, run: func(ctx context.Context) error {
			return read(ctx, task.name)
		}}); err != nil {
			return err
		}
	}
	type channelEvent = event.TypedGenericEvent[liveFanoutEvent]
	type queue = workqueue.TypedRateLimitingInterface[reconcile.Request]
	input := make(chan channelEvent, 4)
	channel := source.TypedChannel(input, handler.TypedFuncs[liveFanoutEvent, reconcile.Request]{
		GenericFunc: func(_ context.Context, e channelEvent, q queue) {
			for _, name := range e.Object.Keys {
				q.Add(reconcile.Request{NamespacedName: client.ObjectKey{Namespace: ns, Name: name}})
			}
		},
	}, source.WithPredicates[liveFanoutEvent, reconcile.Request](
		predicate.TypedFuncs[liveFanoutEvent]{GenericFunc: func(e channelEvent) bool { return e.Object.Enabled }},
	), source.WithBufferSize[liveFanoutEvent, reconcile.Request](1))
	var attached atomic.Int32
	events := source.Func(func(ctx context.Context, q queue) error {
		if err := check(ctx, false); err != nil {
			return err
		}
		if err := channel.Start(ctx, q); err != nil {
			return err
		}
		if attached.Add(1) == 2 {
			input <- channelEvent{Object: liveFanoutEvent{false, []string{"ignored"}}}
			input <- channelEvent{Object: liveFanoutEvent{true, []string{"alpha", "beta"}}}
			input <- channelEvent{Object: liveFanoutEvent{true, nil}}
			input <- channelEvent{Object: liveFanoutEvent{true, []string{"last"}}}
			close(input)
		}
		return nil
	})
	for _, name := range []string{"left", "right"} {
		repeated := true
		err := builder.ControllerManagedBy(mgr).Named(name).For(&core.ConfigMap{}).WatchesRawSource(events).
			WithOptions(controller.Options{SkipNameValidation: &repeated, MaxConcurrentReconciles: 1}).
			Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
				if req.Namespace != ns {
					return reconcile.Result{}, fmt.Errorf("wrong namespace %q", req.Namespace)
				}
				return reconcile.Result{}, read(ctx, name+"-"+req.Name)
			}))
		if err != nil {
			return err
		}
	}
	return mgr.Start(ctx)
}

func TestKubernetesChannelSource(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "fanout-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch"}},
			})
			roots := "/api/v1/namespaces/" + c.ns + "/configmaps"
			trace, front := proxyKubeconfigProtocol(t, c, true)
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return runUpstreamChannel(ctx, front, c.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := c.configured(ctx, binary, "--channel")
				cmd.Stdin = strings.NewReader(c.ns)
				return cmd
			}, upstream)
			defer run.stop(t)
			expect, seen, want := requestChecks(t, run, trace, roots)
			expect("replica", "leader", "left-alpha", "right-alpha", "left-beta", "right-beta", "left-last", "right-last")
			// Closing the event producer must leave both controllers and
			// their shared informer operational.
			_, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "after", Labels: map[string]string{"watched": "yes"}},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			expect("left-after", "right-after")
			awaitMissingMarkerReplies(t, run, trace, roots, want)
			run.stop(t)
			if n := trace.count("WATCH " + roots); n != 1 || !maps.Equal(seen(), want) {
				t.Fatalf("got %d watches and requests %v, want one watch and %v", n, seen(), want)
			}
		})
	}
}
