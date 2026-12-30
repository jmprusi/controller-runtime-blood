//go:build envtest

package integration

import (
	"context"
	"fmt"
	"os/exec"
	"strconv"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// The upstream controller indexes the root by the referenced Node. The
// project controllers install subscriptions lazily. Neither implementation
// has a live GET permission on the referenced Nodes.
func upstreamClusterWatch(ctx context.Context, left, right *testCluster, collection bool) error {
	m, err := manager.New(left.cfg, manager.Options{
		HealthProbeBindAddress: "0", Metrics: metrics.Options{BindAddress: "0"},
		Cache: cache.Options{
			DefaultNamespaces:           map[string]cache.Config{left.ns: {}, right.ns: {}},
			ReaderFailOnMissingInformer: true,
			ByObject: map[client.Object]cache.ByObject{
				&core.ConfigMap{}: {Label: labels.SelectorFromSet(labels.Set{filterEnabled: "true"})},
				&core.Node{}:      {Label: labels.SelectorFromSet(labels.Set{"fixture": left.ns})},
			},
		},
	})
	if err != nil {
		return err
	}
	run, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	const index = "data.node"
	if !collection {
		if err := m.GetFieldIndexer().IndexField(run, &core.ConfigMap{}, index, func(obj client.Object) []string {
			if name := obj.(*core.ConfigMap).Data["node"]; name != "" {
				return []string{name}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	c := m.GetClient()
	affected := func(ctx context.Context, node client.Object) []reconcile.Request {
		var roots core.ConfigMapList
		var filters []client.ListOption
		if !collection {
			filters = append(filters, client.MatchingFields{index: node.GetName()})
		}
		if err := m.GetCache().List(ctx, &roots, filters...); err != nil {
			stop(err)
			return nil
		}
		var out []reconcile.Request
		for i := range roots.Items {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&roots.Items[i])})
		}
		return out
	}
	apply := func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
		var cm core.ConfigMap
		if err := c.Get(ctx, req.NamespacedName, &cm); err != nil {
			return reconcile.Result{}, client.IgnoreNotFound(err)
		}
		var zone string
		if collection {
			nodes := &metav1.PartialObjectMetadataList{}
			nodes.SetGroupVersionKind(core.SchemeGroupVersion.WithKind("NodeList"))
			if err := m.GetCache().List(ctx, nodes, client.MatchingLabels{"mode": "active"}); err != nil {
				return reconcile.Result{}, err
			}
			zone = strconv.Itoa(len(nodes.Items))
		} else if name := cm.Data["node"]; name != "" {
			node := &metav1.PartialObjectMetadata{}
			node.SetGroupVersionKind(core.SchemeGroupVersion.WithKind("Node"))
			err := m.GetCache().Get(ctx, client.ObjectKey{Name: name}, node)
			if err != nil && !apierrors.IsNotFound(err) {
				return reconcile.Result{}, err
			}
			zone = node.Labels["zone"]
		}
		old, present := cm.Annotations[filterMessage]
		if old == zone && present == (zone != "") {
			return reconcile.Result{}, nil
		}
		before := cm.DeepCopy()
		if zone == "" {
			delete(cm.Annotations, filterMessage)
		} else {
			if cm.Annotations == nil {
				cm.Annotations = map[string]string{}
			}
			cm.Annotations[filterMessage] = zone
		}
		return reconcile.Result{}, c.Patch(ctx, &cm, upstreamPatch(before))
	}
	repeat := true
	err = builder.ControllerManagedBy(m).Named("configmap-nodes").For(&core.ConfigMap{}).
		WatchesMetadata(&core.Node{}, handler.EnqueueRequestsFromMapFunc(affected)).
		WithOptions(controller.Options{MaxConcurrentReconciles: 2, SkipNameValidation: &repeat}).
		Complete(reconcile.Func(apply))
	if err != nil {
		return err
	}
	err = m.Start(run)
	if ctx.Err() == nil && context.Cause(run) != nil {
		return context.Cause(run)
	}
	return err
}

func grantNodeWatch(t *testing.T, left *testCluster, writeNames ...string) {
	t.Helper()
	ctx := t.Context()
	access := left.admin.RbacV1()
	meta := metav1.ObjectMeta{Name: "watch-nodes-" + left.ns}
	create := metav1.CreateOptions{}
	rules := []rbac.PolicyRule{{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: []string{"list", "watch"}}}
	if len(writeNames) != 0 {
		rules = append(rules, rbac.PolicyRule{APIGroups: []string{""}, Resources: []string{"nodes"}, ResourceNames: writeNames, Verbs: []string{"get", "patch"}})
	}
	_, err := access.ClusterRoles().Create(ctx, &rbac.ClusterRole{ObjectMeta: meta, Rules: rules}, create)
	checkAPI(t, err)
	_, err = access.ClusterRoleBindings().Create(ctx, &rbac.ClusterRoleBinding{
		ObjectMeta: meta, RoleRef: rbac.RoleRef{APIGroup: rbac.GroupName, Kind: "ClusterRole", Name: meta.Name},
		Subjects: []rbac.Subject{{Kind: "ServiceAccount", Name: "greeting-worker", Namespace: left.ns}},
	}, create)
	checkAPI(t, err)
	reader, err := kubernetes.NewForConfig(left.cfg)
	checkAPI(t, err)
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err = reader.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		if !apierrors.IsForbidden(err) || time.Now().After(deadline) {
			checkAPI(t, err)
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if _, err := reader.CoreV1().Nodes().Get(ctx, "first-"+left.ns, metav1.GetOptions{}); !apierrors.IsForbidden(err) {
		t.Fatalf("unexpected Node GET access: %v", err)
	}
	if _, err := reader.CoreV1().ConfigMaps("").List(ctx, metav1.ListOptions{}); !apierrors.IsForbidden(err) {
		t.Fatalf("unexpected cluster-wide ConfigMap LIST access: %v", err)
	}
}

func TestKubernetesDynamicCluster(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			left, right := pairedNamespaces(t, cfg, "-nodes-"+binary)
			grantNodeWatch(t, left)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			nodes := left.admin.CoreV1().Nodes()
			createNode := func(id, zone string) *core.Node {
				n, err := nodes.Create(ctx, &core.Node{ObjectMeta: metav1.ObjectMeta{Name: id + "-" + left.ns, Labels: map[string]string{"zone": zone, "fixture": left.ns}}}, metav1.CreateOptions{})
				checkAPI(t, err)
				return n
			}
			first := createNode("first", "east")
			second := createNode("second", "west")
			createRoot := func(cluster *testCluster) *core.ConfigMap {
				cm, err := cluster.admin.CoreV1().ConfigMaps(cluster.ns).Create(ctx, &core.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: "same", Labels: map[string]string{filterEnabled: "true"}, Annotations: map[string]string{"other.example/keep": "ours"}},
					Data:       map[string]string{"node": first.Name},
				}, metav1.CreateOptions{})
				checkAPI(t, err)
				return cm
			}
			a, b := createRoot(left), createRoot(right)
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return upstreamClusterWatch(ctx, left, right, false) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				return left.command(ctx, binary, "manager", "in-cluster", "--watch", "--cache", "--share-informers", "--watch-list", "--workers=2",
					"--controller=messages,v1,ConfigMap,"+left.ns+"+"+right.ns+",message",
					"--watch-cluster-value=messages,v1,Node,data.node,metadata.labels.zone",
					"--metadata-only=messages,v1,Node", "--watch-label-selector=messages,v1,Node,fixture="+left.ns)
			}, upstream)
			defer run.stop(t)
			wait := func(step, one, two string) {
				t.Helper()
				awaitOperator(t, run, step, func() (bool, string) {
					for _, tc := range []struct {
						cm   **core.ConfigMap
						want string
					}{{&a, one}, {&b, two}} {
						old := *tc.cm
						got, err := left.admin.CoreV1().ConfigMaps(old.Namespace).Get(ctx, old.Name, metav1.GetOptions{})
						checkAPI(t, err)
						if got.UID != old.UID || got.Data["node"] != old.Data["node"] || got.Annotations["other.example/keep"] != "ours" {
							t.Fatalf("invalid root: %v", got)
						}
						zone, exists := got.Annotations[filterMessage]
						if zone != tc.want || exists != (tc.want != "") {
							return false, fmt.Sprintf("%s zone %q (present %t), want %q", got.Namespace, zone, exists, tc.want)
						}
						*tc.cm = got
					}
					return true, ""
				})
			}
			wait("initial subscription", "east", "east")
			change := func(n *core.Node, fixture, zone string) *core.Node {
				n.Labels["fixture"], n.Labels["zone"] = fixture, zone
				obj, err := nodes.Update(ctx, n, metav1.UpdateOptions{})
				checkAPI(t, err)
				return obj
			}
			first = change(first, left.ns, "south")
			wait("one Node wakes both namespaces", "south", "south")
			b.Data["node"] = second.Name
			var err error
			b, err = right.admin.CoreV1().ConfigMaps(right.ns).Update(ctx, b, metav1.UpdateOptions{})
			checkAPI(t, err)
			wait("rebind one root", "south", "west")
			pinned := b.ResourceVersion
			first = change(first, "excluded", "north")
			wait("filtered out", "", "west")
			first = change(first, left.ns, "north")
			wait("re-enter filter", "north", "west")
			checkAPI(t, nodes.Delete(ctx, first.Name, metav1.DeleteOptions{}))
			wait("Node deletion", "", "west")
			created := createNode("first", "new")
			if created.UID == first.UID {
				t.Fatal("expected replacement UID")
			}
			wait("same name with a new UID", "new", "west")
			run.stop(t)
			last, err := right.admin.CoreV1().ConfigMaps(right.ns).Get(ctx, b.Name, metav1.GetOptions{})
			checkAPI(t, err)
			if last.ResourceVersion != pinned {
				t.Fatal("unrelated changes rewrote rebound root")
			}
		})
	}
}
