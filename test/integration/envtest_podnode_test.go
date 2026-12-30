//go:build envtest

package integration

import (
	"context"
	"fmt"
	"os/exec"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const podEnabled = "mirror.blood.dev/enabled"
const podNode = "mirror.blood.dev/node"

// The callback index in the standalone application should behave like the
// upstream cache index, including when a single Pod mounts the same source twice.
func upstreamPodNode(ctx context.Context, cfg *rest.Config, ns string) error {
	mgr, err := manager.New(cfg, manager.Options{
		HealthProbeBindAddress: "0", Metrics: metrics.Options{BindAddress: "0"},
		Cache: cache.Options{
			DefaultNamespaces: map[string]cache.Config{ns: {}},
			ByObject: map[client.Object]cache.ByObject{
				&core.Pod{}: {Label: labels.SelectorFromSet(labels.Set{podEnabled: "true"})},
			},
		},
	})
	if err != nil {
		return err
	}
	const field = "spec.volumes.configMap.name"
	if err := mgr.GetFieldIndexer().IndexField(ctx, &core.Pod{}, field, func(obj client.Object) []string {
		var keys []string
		for _, volume := range obj.(*core.Pod).Spec.Volumes {
			if cm := volume.ConfigMap; cm != nil {
				keys = append(keys, cm.Name)
			}
		}
		return keys
	}); err != nil {
		return err
	}
	run, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	wake := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		var pods core.PodList
		if err := mgr.GetCache().List(ctx, &pods, client.InNamespace(ns), client.MatchingFields{field: obj.GetName()}); err != nil {
			stop(err)
			return nil
		}
		var queue []reconcile.Request
		for i := range pods.Items {
			queue = append(queue, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&pods.Items[i])})
		}
		return queue
	})
	repeat := true
	err = builder.ControllerManagedBy(mgr).Named("podnode").
		For(&core.Pod{}, builder.WithPredicates(predicate.LabelChangedPredicate{})).
		Watches(&core.ConfigMap{}, wake).
		WithOptions(controller.Options{SkipNameValidation: &repeat, MaxConcurrentReconciles: 1}).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			var pod core.Pod
			if err := mgr.GetAPIReader().Get(ctx, req.NamespacedName, &pod); err != nil {
				return reconcile.Result{}, client.IgnoreNotFound(err)
			}
			if !pod.DeletionTimestamp.IsZero() || pod.Labels[podEnabled] != "true" || pod.Annotations[podNode] == pod.Spec.NodeName {
				return reconcile.Result{}, nil
			}
			before := pod.DeepCopy()
			if pod.Annotations == nil {
				pod.Annotations = map[string]string{}
			}
			pod.Annotations[podNode] = pod.Spec.NodeName
			return reconcile.Result{}, mgr.GetClient().Patch(ctx, &pod, upstreamPatch(before))
		}))
	if err != nil {
		return err
	}
	err = mgr.Start(run)
	if ctx.Err() == nil && context.Cause(run) != nil {
		return context.Cause(run)
	}
	return err
}

func (c *testCluster) seedPodNode(t *testing.T, ctx context.Context, name, enabled string, mounts ...string) {
	t.Helper()
	pod := &core.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Labels: map[string]string{podEnabled: enabled},
			Annotations: map[string]string{"another.example/keep": "yes"},
		},
		Spec: core.PodSpec{
			NodeName:   "node-" + name,
			Containers: []core.Container{{Name: "app", Image: "localhost/fixture:lab", ImagePullPolicy: core.PullNever}},
		},
	}
	for i, cm := range mounts {
		vol := fmt.Sprintf("mount-%d", i)
		pod.Spec.Volumes = append(pod.Spec.Volumes, core.Volume{Name: vol, VolumeSource: core.VolumeSource{
			ConfigMap: &core.ConfigMapVolumeSource{LocalObjectReference: core.LocalObjectReference{Name: cm}},
		}})
		pod.Spec.Containers[0].VolumeMounts = append(pod.Spec.Containers[0].VolumeMounts, core.VolumeMount{Name: vol, MountPath: "/" + vol})
	}
	_, err := c.admin.CoreV1().Pods(c.ns).Create(ctx, pod, metav1.CreateOptions{})
	checkAPI(t, err)
}

func TestKubernetesPodNode(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "podnode"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "podnode-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"get", "list", "watch", "patch"}},
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"list", "watch"}},
			})
			c.seedPodNode(t, ctx, "web", "true", "settings", "settings", "other")
			c.seedPodNode(t, ctx, "worker", "true", "batch")
			c.seedPodNode(t, ctx, "ignored", "false", "settings")
			trace, front := proxyKubeconfigProtocol(t, c, true)
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return upstreamPodNode(ctx, front, c.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				return c.configured(ctx, binary, "kubeconfig", c.ns, "--kubeconfig-server-options", "--http2", "--watch-configmaps", "--event-filter=labels")
			}, upstream)
			defer run.stop(t)
			pods := c.admin.CoreV1().Pods(c.ns)
			configs := c.admin.CoreV1().ConfigMaps(c.ns)
			prefix := "/api/v1/namespaces/" + c.ns + "/"
			expect := func(phase, web, worker string) {
				t.Helper()
				awaitOperator(t, run, phase, func() (bool, string) {
					for name, want := range map[string]string{"web": web, "worker": worker, "ignored": ""} {
						pod, err := pods.Get(ctx, name, metav1.GetOptions{})
						checkAPI(t, err)
						if pod.Annotations["another.example/keep"] != "yes" {
							t.Fatal("lost unrelated annotation")
						}
						if got := pod.Annotations[podNode]; got != want {
							return false, fmt.Sprintf("%s has %q, want %q", name, got, want)
						}
					}
					return trace.count("WATCH "+prefix+"configmaps") > 0 && trace.count("WATCH "+prefix+"pods") > 0, "waiting for subscriptions"
				})
			}
			expect("initial state", "node-web", "node-worker")
			webReads := trace.count("ok GET " + prefix + "pods/web")
			workerReads := trace.count("ok GET " + prefix + "pods/worker")
			// Suppress root annotation notifications. Each repair must come
			// from a matching ConfigMap event, with no ConfigMap GET access.
			drift := func(name string) {
				t.Helper()
				_, err := pods.Patch(ctx, name, types.MergePatchType, []byte(`{"metadata":{"annotations":{"mirror.blood.dev/node":"drift"}}}`), metav1.PatchOptions{})
				checkAPI(t, err)
			}
			drift("web")
			drift("worker")
			create := func(name string) {
				t.Helper()
				_, err := configs.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
				checkAPI(t, err)
			}
			create("settings")
			expect("duplicate mounts wake once", "node-web", "drift")
			drift("web")
			checkAPI(t, configs.Delete(ctx, "settings", metav1.DeleteOptions{}))
			expect("deleted ConfigMap", "node-web", "drift")
			create("batch")
			expect("other Pod", "node-web", "node-worker")
			run.stop(t)
			for name, want := range map[string]int{"web": 3, "worker": 2, "ignored": 0} {
				if n := trace.count("PATCH " + prefix + "pods/" + name); n != want {
					t.Errorf("%s patched %d times, want %d", name, n, want)
				}
			}
			if web := trace.count("ok GET "+prefix+"pods/web") - webReads; web != 2 {
				t.Errorf("web read %d times for two ConfigMap changes, want 2", web)
			}
			if worker := trace.count("ok GET "+prefix+"pods/worker") - workerReads; worker != 1 {
				t.Errorf("worker read %d times for one ConfigMap change, want 1", worker)
			}
			if trace.count("GET "+prefix+"pods/ignored") != 0 {
				t.Fatal("queried a filtered Pod")
			}
		})
	}
}
