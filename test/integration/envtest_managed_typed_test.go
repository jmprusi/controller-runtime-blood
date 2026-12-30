//go:build envtest

package integration

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math"
	"os/exec"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

var assignmentGVK = schema.GroupVersionKind{Group: "lab.example", Version: "v1", Kind: "ShardAssignment"}

func runUpstreamAssignments(ctx context.Context, cfg *rest.Config, ns string) error {
	return runObservedAssignments(ctx, cfg, ns, fmt.Sprintf("assignments-%d", metricsRun.Add(1)), "0", 0, nil)
}

func runObservedAssignments(ctx context.Context, cfg *rest.Config, ns, name, address string, deadline time.Duration, records *bytes.Buffer) error {
	opts := manager.Options{
		Metrics: metrics.Options{BindAddress: address}, HealthProbeBindAddress: "0",
		Cache: cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
	}
	if records != nil {
		opts.Logger = testReconcileLogger(records)
	}
	m, err := manager.New(cfg, opts)
	if err != nil {
		return err
	}
	ctl, err := controller.NewTyped(name, m, controller.TypedOptions[shardKey]{
		MaxConcurrentReconciles: 2, ReconciliationTimeout: deadline,
		Reconciler: reconcile.TypedFunc[shardKey](func(ctx context.Context, key shardKey) (reconcile.Result, error) {
			if records != nil {
				ctrllog.FromContext(ctx).Info("assignment-reconcile", "applicationID", controller.ReconcileIDFromContext(ctx))
			}
			return reconcileShard(ctx, m.GetAPIReader(), m.GetClient(), key)
		}),
	})
	if err != nil {
		return err
	}

	// Each event requests only the current assignment. Revoking or moving
	// an assignment does not erase previously completed work.
	enqueue := func(obj *unstructured.Unstructured, q workqueue.TypedRateLimitingInterface[shardKey]) {
		if obj.GetDeletionTimestamp() != nil {
			return
		}
		target, ok, _ := unstructured.NestedString(obj.Object, "spec", "target")
		if !ok {
			return
		}
		shard, ok, _ := unstructured.NestedInt64(obj.Object, "spec", "shard")
		if ok && shard >= 0 {
			q.Add(shardKey{obj.GetNamespace(), target, uint64(shard)})
		}
	}
	template := new(unstructured.Unstructured)
	template.SetGroupVersionKind(assignmentGVK)
	err = ctl.Watch(source.TypedKind(m.GetCache(), template, handler.TypedFuncs[*unstructured.Unstructured, shardKey]{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[*unstructured.Unstructured], q workqueue.TypedRateLimitingInterface[shardKey]) {
			enqueue(e.Object, q)
		},
		UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[*unstructured.Unstructured], q workqueue.TypedRateLimitingInterface[shardKey]) {
			enqueue(e.ObjectNew, q)
		},
	}))
	if err != nil {
		return err
	}
	return m.Start(ctx)
}

func TestKubernetesManagedTypedController(t *testing.T) {
	cfg, _ := startControlPlane(t)
	cli := newLabKubectl(t, cfg)
	cli.run(t, "apply", "-f", "../../examples/stream/shardassignment.yaml")
	cli.run(t, "wait", "--for=condition=Established", "crd/shardassignments.lab.example", "--timeout=8s")
	dyn, err := dynamic.NewForConfig(cfg)
	checkAPI(t, err)
	gvr := assignmentGVK.GroupVersion().WithResource("shardassignments")
	for _, binary := range []string{"upstream", "reference", controllerLab, "stream"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 28*time.Second)
			defer cancel()
			const target = "partitions"
			c := createScopedOperator(t, cfg, "managed-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{"lab.example"}, Resources: []string{"shardassignments"}, Verbs: []string{"list", "watch"}},
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{target}, Verbs: []string{"get", "patch"}},
			})
			c.awaitConfigMapAccess(t, "get", target)
			roots := dyn.Resource(gvr).Namespace(c.ns)
			cms := c.admin.CoreV1().ConfigMaps(c.ns)
			initial, err := cms.Create(ctx, &core.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: target, Labels: map[string]string{"app": "unrelated"}},
				Data:       map[string]string{"keep": "value"}, BinaryData: map[string][]byte{"keep-binary": {0, 255}},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			create := func(name string, shard int64) (*unstructured.Unstructured, error) {
				obj := &unstructured.Unstructured{Object: map[string]any{
					"spec": map[string]any{"target": target, "shard": shard},
				}}
				obj.SetGroupVersionKind(assignmentGVK)
				obj.SetName(name)
				obj.SetNamespace(c.ns)
				return roots.Create(ctx, obj, metav1.CreateOptions{})
			}
			if _, err := create("invalid", -1); !apierrors.IsInvalid(err) {
				t.Fatalf("CRD admitted invalid shard: %v", err)
			}
			a, err := create("one", 1<<53)
			checkAPI(t, err)
			_, err = create("two", 1<<53+1)
			checkAPI(t, err)
			collection := "/api/v1/namespaces/" + c.ns + "/configmaps"
			rootPath := "/apis/lab.example/v1/namespaces/" + c.ns + "/shardassignments"
			path := collection + "/" + target
			trace, front := gateShardPatches(t, ctx, c, path)
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return runUpstreamAssignments(ctx, front, c.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				return c.configured(ctx, binary, "assignments", "kubeconfig", c.ns, "--watch", "--workers=2", "--http2", "--kubeconfig-server-options")
			}, upstream)
			defer run.stop(t)
			check := func(phase string, want map[string]string, reads, patches int) *core.ConfigMap {
				t.Helper()
				var got *core.ConfigMap
				awaitOperator(t, run, phase, func() (bool, string) {
					cm, err := cms.Get(ctx, target, metav1.GetOptions{})
					checkAPI(t, err)
					got = cm
					return maps.Equal(cm.Data, want) && trace.count("ok GET "+path) >= reads && trace.count("ok PATCH "+path) == patches && trace.count("WATCH "+rootPath) > 0,
						fmt.Sprintf("data %v reads %d writes %d", cm.Data, trace.count("ok GET "+path), trace.count("ok PATCH "+path))
				})
				if got.UID != initial.UID || !maps.Equal(got.Labels, initial.Labels) || !maps.EqualFunc(got.BinaryData, initial.BinaryData, bytes.Equal) {
					t.Fatal("write changed unrelated ConfigMap fields")
				}
				return got
			}
			want := map[string]string{"keep": "value", "shard-9007199254740992": "ready", "shard-9007199254740993": "ready"}
			first := check("two distinct keys and a real 409", want, 3, 2)
			a.SetLabels(map[string]string{"repeat": "yes"})
			a, err = roots.Update(ctx, a, metav1.UpdateOptions{})
			checkAPI(t, err)
			same := check("metadata event rechecks without writing", want, 4, 2)
			if same.ResourceVersion != first.ResourceVersion {
				t.Fatal("converged event wrote a second time")
			}
			checkAPI(t, roots.Delete(ctx, "two", metav1.DeleteOptions{}))
			checkAPI(t, unstructured.SetNestedField(a.Object, int64(math.MaxInt64), "spec", "shard"))
			_, err = roots.Update(ctx, a, metav1.UpdateOptions{})
			checkAPI(t, err)
			want["shard-9223372036854775807"] = "ready"
			check("live typed key after deletion", want, 5, 3)
			run.stop(t)
			for op, n := range map[string]int{
				"GET " + path: 5, "ok GET " + path: 5, "PATCH " + path: 4, "ok PATCH " + path: 3,
				"GET " + collection: 0, "WATCH " + collection: 0, "GET " + rootPath + "/one": 0, "GET " + rootPath + "/two": 0,
			} {
				if got := trace.count(op); got != n {
					t.Errorf("%s count %d want %d", op, got, n)
				}
			}
		})
	}
}
