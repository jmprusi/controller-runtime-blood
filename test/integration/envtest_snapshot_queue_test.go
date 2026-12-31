//go:build envtest

package integration

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"sync"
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
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func upstreamSnapshotQueue(ctx context.Context, cfg *rest.Config, ns string) error {
	mgr, err := manager.New(cfg, manager.Options{
		HealthProbeBindAddress: "0", Metrics: metrics.Options{BindAddress: "0"},
		Cache: cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}, ByObject: map[client.Object]cache.ByObject{
			&core.ConfigMap{}: {Label: labels.SelectorFromSet(labels.Set{filterEnabled: "true"})},
		}},
	})
	if err != nil {
		return err
	}
	options := controller.Options{SkipNameValidation: new(true), MaxConcurrentReconciles: 2,
		NewQueue: func(_ string, _ workqueue.TypedRateLimiter[reconcile.Request]) workqueue.TypedRateLimitingInterface[reconcile.Request] {
			return workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		},
	}
	c := mgr.GetClient()
	err = builder.ControllerManagedBy(mgr).Named("messages").For(&core.ConfigMap{}).WithOptions(options).Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
		var row core.ConfigMap
		if err := c.Get(ctx, req.NamespacedName, &row); err != nil {
			return reconcile.Result{}, client.IgnoreNotFound(err)
		}
		if row.Annotations[filterMessage] == row.Data["message"] {
			return reconcile.Result{}, nil
		}
		before := row.DeepCopy()
		if row.Annotations == nil {
			row.Annotations = map[string]string{}
		}
		row.Annotations[filterMessage] = row.Data["message"]
		return reconcile.Result{}, c.Patch(ctx, &row, upstreamPatch(before))
	}))
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

// Hold the acknowledgement of a successful PATCH, not the write itself.
// A later object's repair fences the updates on the same watch and proves a
// second worker can progress while the first key is still in flight.
func TestKubernetesSnapshotQueue(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "snapshot-"+binary, []rbac.PolicyRule{{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"list", "watch", "patch"}}})
			maps := c.admin.CoreV1().ConfigMaps(c.ns)
			create := func(name, value, enabled string) *core.ConfigMap {
				t.Helper()
				row, err := maps.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{filterEnabled: enabled}, Annotations: map[string]string{"other.example/keep": "safe"}}, Data: map[string]string{"message": value}}, metav1.CreateOptions{})
				checkAPI(t, err)
				return row
			}
			initial := create("busy", "initial", "true")
			excluded := create("outside", "private", "false")
			path := "/api/v1/namespaces/" + c.ns + "/configmaps"
			var held atomic.Bool
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			trace, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
				if op == "WATCH "+path || op == "GET "+path {
					if r.URL.Query().Get("labelSelector") != filterEnabled+"=true" {
						t.Errorf("missing collection selector on %s", op)
					}
				}
				if strings.HasPrefix(op, "GET "+path+"/") {
					t.Errorf("unexpected live object read %s", op)
				}
				return false
			}, func(r *http.Response) {
				if r.Request.Method == "PATCH" && r.Request.URL.Path == path+"/busy" && r.StatusCode == 200 && held.CompareAndSwap(false, true) {
					select {
					case <-release:
					case <-r.Request.Context().Done():
					case <-ctx.Done():
					}
				}
			})
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return upstreamSnapshotQueue(ctx, front, c.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				return c.configured(ctx, binary, "manager", "kubeconfig", "--kubeconfig-server-options", "--http2", "--watch", "--cache", "--share-informers", "--workers=2", "--controller=messages,v1,ConfigMap,"+c.ns+",message", "--concurrent-queue=messages")
			}, upstream)
			defer run.stop(t)
			defer unblock()
			read := func(seed *core.ConfigMap) *core.ConfigMap {
				t.Helper()
				row, err := maps.Get(ctx, seed.Name, metav1.GetOptions{})
				checkAPI(t, err)
				if row.UID != seed.UID || row.Annotations["other.example/keep"] != "safe" {
					t.Fatalf("identity or unrelated annotation changed on %s", seed.Name)
				}
				return row
			}
			awaitOperator(t, run, "initial PATCH held", func() (bool, string) { return held.Load(), "initial PATCH not acknowledged by API" })
			busy := read(initial)
			if busy.Annotations[filterMessage] != "initial" {
				t.Fatal("initial write did not persist")
			}
			for _, value := range []string{"first", "second", "latest"} {
				busy.Data["message"] = value
				var err error
				busy, err = maps.Update(ctx, busy, metav1.UpdateOptions{})
				checkAPI(t, err)
			}
			repaired := func(seed *core.ConfigMap, value string) {
				t.Helper()
				awaitOperator(t, run, "repair "+seed.Name, func() (bool, string) {
					row := read(seed)
					return row.Data["message"] == value && row.Annotations[filterMessage] == value, fmt.Sprintf("got %q, want %q", row.Annotations[filterMessage], value)
				})
			}
			repaired(create("peer", "parallel", "true"), "parallel")
			if trace.count("PATCH "+path+"/busy") != 1 || read(initial).Annotations[filterMessage] != "initial" {
				t.Fatal("multiple workers reconciled one busy key")
			}
			unblock()
			repaired(initial, "latest")
			repaired(create("barrier", "last", "true"), "last")
			run.stop(t)
			if _, found := read(excluded).Annotations[filterMessage]; found {
				t.Fatal("controller modified an excluded ConfigMap")
			}
			if trace.count("WATCH "+path) != 1 {
				t.Fatal("expected a single shared ConfigMap watch")
			}
			for name, want := range map[string]int{"busy": 2, "peer": 1, "barrier": 1, "outside": 0} {
				op := "PATCH " + path + "/" + name
				if n := trace.count(op); n != want || trace.count("ok "+op) != want {
					t.Fatalf("%s: %d attempts, %d successes, want %d", op, n, trace.count("ok "+op), want)
				}
			}
		})
	}
}
