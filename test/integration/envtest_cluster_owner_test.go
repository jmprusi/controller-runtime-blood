//go:build envtest

package integration

import (
	"context"
	"fmt"
	"os/exec"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// A Node has no spec.message. The example policy removes a stale annotation.
// Ignore annotation-only changes on the parent. Only a child notification
// should repair a deliberately introduced annotation after initial sync.
func upstreamClusterOwner(ctx context.Context, left, right *testCluster, every bool) error {
	m, err := manager.New(left.cfg, manager.Options{
		HealthProbeBindAddress: "0", Metrics: metrics.Options{BindAddress: "0"},
		Cache: cache.Options{
			DefaultNamespaces:           map[string]cache.Config{left.ns: {}, right.ns: {}},
			ReaderFailOnMissingInformer: true,
			ByObject: map[client.Object]cache.ByObject{
				&core.Node{}: {Label: labels.SelectorFromSet(labels.Set{filterEnabled: "true", "fixture": left.ns})},
			},
		},
	})
	if err != nil {
		return err
	}
	c := m.GetClient()
	repair := func(ctx context.Context, key reconcile.Request) (reconcile.Result, error) {
		var node core.Node
		if err := c.Get(ctx, key.NamespacedName, &node); err != nil {
			return reconcile.Result{}, client.IgnoreNotFound(err)
		}
		if _, drift := node.Annotations[filterMessage]; !drift {
			return reconcile.Result{}, nil
		}
		before := node.DeepCopy()
		delete(node.Annotations, filterMessage)
		return reconcile.Result{}, c.Patch(ctx, &node, upstreamPatch(before))
	}
	repeat := true
	opts := []builder.OwnsOption{builder.OnlyMetadata}
	if every {
		opts = append(opts, builder.MatchEveryOwner)
	}
	err = builder.ControllerManagedBy(m).Named("scoped-node-owners").
		For(&core.Node{}, builder.WithPredicates(predicate.LabelChangedPredicate{})).
		Owns(&core.ConfigMap{}, opts...).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1, SkipNameValidation: &repeat}).
		Complete(reconcile.Func(repair))
	if err != nil {
		return err
	}
	return m.Start(ctx)
}

func TestKubernetesClusterOwner(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		for _, mode := range []string{"controller", "every"} {
			t.Run(binary+"/"+mode, func(t *testing.T) {
				every := mode == "every"
				ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
				defer cancel()
				left, right := pairedNamespaces(t, cfg, "-owner-"+binary+"-"+mode)
				names := []string{"one-" + left.ns, "two-" + left.ns, "barrier-" + left.ns}
				grantNodeWatch(t, left, names...)
				nodes := left.admin.CoreV1().Nodes()
				create := func(i int) *core.Node {
					node, err := nodes.Create(ctx, &core.Node{ObjectMeta: metav1.ObjectMeta{
						Name: names[i], Labels: map[string]string{filterEnabled: "true", "fixture": left.ns},
						Annotations: map[string]string{filterMessage: "old", "other.example/keep": "yes"},
					}}, metav1.CreateOptions{})
					checkAPI(t, err)
					return node
				}
				a, b := create(0), create(1)
				var upstream func(context.Context) error
				if binary == "upstream" {
					upstream = func(ctx context.Context) error { return upstreamClusterOwner(ctx, left, right, every) }
				}
				run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
					args := []string{"manager", "in-cluster", "--watch", "--cache", "--share-informers", "--watch-list", "--workers=1",
						"--controller=nodes,v1,Node,-,message", "--event-filter=nodes,labels",
						"--watch-label-selector=nodes,v1,Node,fixture=" + left.ns, "--metadata-only=nodes,v1,ConfigMap",
						"--owns-from=nodes,v1,ConfigMap," + left.ns + "+" + right.ns}
					if every {
						args = append(args, "--match-every-owner=nodes,v1,ConfigMap")
					}
					return left.command(ctx, binary, args...)
				}, upstream)
				defer run.stop(t)
				get := func(n *core.Node) *core.Node {
					t.Helper()
					live, err := nodes.Get(ctx, n.Name, metav1.GetOptions{})
					checkAPI(t, err)
					if live.UID != n.UID || live.Annotations["other.example/keep"] != "yes" {
						t.Fatalf("changed root identity or foreign fields: %v", live)
					}
					return live
				}
				repaired := func(phase string, n *core.Node) {
					t.Helper()
					awaitOperator(t, run, phase, func() (bool, string) {
						live := get(n)
						_, stale := live.Annotations[filterMessage]
						return !stale, fmt.Sprintf("node %s annotations %v", live.Name, live.Annotations)
					})
				}
				drift := func(n *core.Node) {
					t.Helper()
					live := get(n)
					live.Annotations[filterMessage] = "drift"
					_, err := nodes.Update(ctx, live, metav1.UpdateOptions{})
					checkAPI(t, err)
				}
				unchanged := func(n *core.Node) {
					t.Helper()
					if live := get(n); live.Annotations[filterMessage] != "drift" {
						t.Fatalf("unexpected repair of %s: %v", n.Name, live.Annotations)
					}
				}
				link := func(n *core.Node) []metav1.OwnerReference {
					yes := true
					ref := metav1.OwnerReference{APIVersion: "v1", Kind: "Node", Name: n.Name, UID: n.UID}
					if !every {
						ref.Controller = &yes
					}
					return []metav1.OwnerReference{ref}
				}
				child := func(ns string, n *core.Node) *core.ConfigMap {
					cm, err := left.admin.CoreV1().ConfigMaps(ns).Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{
						Name: "same", Namespace: ns, OwnerReferences: link(n),
					}}, metav1.CreateOptions{})
					checkAPI(t, err)
					return cm
				}
				repaired("first initial root", a)
				repaired("second initial root", b)
				drift(a)
				drift(b)
				// A later creation on this same Node watch proves both updates
				// reached the controller without relying on fixed sleeps.
				barrier := create(2)
				repaired("root notification barrier", barrier)
				unchanged(a)
				unchanged(b)
				first := child(left.ns, a)
				repaired("left namespace routes to first cluster owner", a)
				unchanged(b)
				child(right.ns, b)
				repaired("same name in right namespace reaches second owner", b)
				drift(a)
				drift(b)
				// An accepted event on the same watch acts as a barrier.
				waitDrift := func(signal string) {
					t.Helper()
					marker := get(barrier)
					marker.Annotations[filterMessage] = "drift"
					marker.Labels["signal"] = signal
					_, err := nodes.Update(ctx, marker, metav1.UpdateOptions{})
					checkAPI(t, err)
					repaired("root notification barrier "+signal, marker)
					unchanged(a)
					unchanged(b)
				}
				waitDrift("transfer")
				first.OwnerReferences = link(b)
				children := left.admin.CoreV1().ConfigMaps(left.ns)
				_, err := children.Update(ctx, first, metav1.UpdateOptions{})
				checkAPI(t, err)
				repaired("moving a child wakes previous owner", a)
				repaired("moving a child wakes new owner", b)
				drift(a)
				drift(b)
				waitDrift("both")
				refs := append(link(a), link(b)...)
				yes, no := true, false
				refs[0].Controller, refs[1].Controller = &yes, &no
				_, err = children.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "multi", OwnerReferences: refs}}, metav1.CreateOptions{})
				checkAPI(t, err)
				repaired("matching controller", a)
				if every {
					repaired("matching non-controller", b)
					drift(a)
					drift(b)
					waitDrift("delete")
					checkAPI(t, children.Delete(ctx, "multi", metav1.DeleteOptions{}))
					repaired("deletion reaches controller", a)
					repaired("deletion reaches ordinary owner", b)
				} else {
					unchanged(b)
				}
			})
		}
	}
}
