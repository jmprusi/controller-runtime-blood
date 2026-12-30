//go:build envtest

package integration

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Force ordinary LIST then WATCH for this comparison. With streaming
// initialization the server needs a completion bookmark. That path has its
// own test in TestKubernetesManagerStreaming.
type listFirstWatcher struct {
	toolscache.ListerWatcher
	toolscache.ListerWatcherWithContext
}

func (listFirstWatcher) IsWatchListSemanticsUnSupported() bool { return true }

func listFirstInformer(lw toolscache.ListerWatcher, obj runtime.Object, period time.Duration, indexes toolscache.Indexers) toolscache.SharedIndexInformer {
	source := listFirstWatcher{lw, toolscache.ToListerWatcherWithContext(lw)}
	return toolscache.NewSharedIndexInformer(source, obj, period, indexes)
}

// Keep the same effective policy in both variants. In the first the
// default strips managed fields and one namespace opts back in. In the
// second the whole kind opts back in and one namespace explicitly strips.
func upstreamNamespaceTransforms(ctx context.Context, cfg *rest.Config, left, right string, retainKind bool) error {
	identity := func(obj any) (any, error) { return obj, nil }
	strip := cache.TransformStripManagedFields()
	byConfig := cache.ByObject{Namespaces: map[string]cache.Config{left: {Transform: identity, EnableWatchBookmarks: new(true)}, right: {}}}
	if retainKind {
		byConfig.Transform = identity
		byConfig.EnableWatchBookmarks = new(true)
		byConfig.Namespaces = map[string]cache.Config{left: {}, right: {Transform: strip, EnableWatchBookmarks: new(false)}}
	}
	mgr, err := manager.New(cfg, manager.Options{
		Metrics: metrics.Options{BindAddress: "0"}, HealthProbeBindAddress: "0",
		Client: client.Options{Cache: &client.CacheOptions{Unstructured: true}},
		Cache: cache.Options{DefaultTransform: strip, ReaderFailOnMissingInformer: true,
			DefaultEnableWatchBookmarks: new(false), NewInformer: listFirstInformer,
			DefaultNamespaces: map[string]cache.Config{left: {}, right: {}},
			ByObject: map[client.Object]cache.ByObject{
				upstreamGreeting(): {Label: labels.SelectorFromSet(labels.Set{filterEnabled: "true"})},
				&core.ConfigMap{}:  byConfig,
			},
		},
	})
	if err != nil {
		return err
	}
	opts := controller.Options{SkipNameValidation: new(true)}
	if retainKind {
		opts.NewQueue = func(name string, limiter workqueue.TypedRateLimiter[reconcile.Request]) workqueue.TypedRateLimitingInterface[reconcile.Request] {
			return workqueue.NewTypedRateLimitingQueueWithConfig(limiter, workqueue.TypedRateLimitingQueueConfig[reconcile.Request]{Name: name})
		}
	}
	err = builder.ControllerManagedBy(mgr).Named("transforms").For(upstreamGreeting()).
		Watches(&core.ConfigMap{}, &handler.EnqueueRequestForObject{}).
		WithOptions(opts).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			api := mgr.GetClient()
			obj := upstreamGreeting()
			if err := api.Get(ctx, req.NamespacedName, obj); err != nil {
				return reconcile.Result{}, client.IgnoreNotFound(err)
			}
			var item core.ConfigMap
			err := api.Get(ctx, req.NamespacedName, &item)
			if err != nil && !apierrors.IsNotFound(err) {
				return reconcile.Result{}, err
			}
			expected := ""
			if len(item.ManagedFields) > 0 {
				expected = item.ManagedFields[0].Manager
			}
			annotations := obj.GetAnnotations()
			if annotations[filterMessage] == expected {
				return reconcile.Result{}, nil
			}
			before := obj.DeepCopy()
			if expected == "" {
				delete(annotations, filterMessage)
			} else {
				annotations[filterMessage] = expected
			}
			obj.SetAnnotations(annotations)
			return reconcile.Result{}, api.Patch(ctx, obj, upstreamPatch(before))
		}))
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

func TestKubernetesNamespaceTransforms(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		for _, mode := range []string{"default", "kind"} {
			t.Run(binary+"/"+mode, func(t *testing.T) {
				left, right := pairedNamespaces(t, cfg, "-projection-"+mode+"-"+binary)
				ctx, cancel := context.WithTimeout(t.Context(), 28*time.Second)
				defer cancel()
				clusters := []*testCluster{left, right}
				seed := func(name string) {
					t.Helper()
					for _, c := range clusters {
						owner := "operator-" + name
						cm, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{
							ObjectMeta: metav1.ObjectMeta{Name: name}, Data: map[string]string{"value": name},
						}, metav1.CreateOptions{FieldManager: owner})
						checkAPI(t, err)
						if len(cm.ManagedFields) != 1 || cm.ManagedFields[0].Manager != owner {
							t.Fatal("expected one managed field owner")
						}
						root := upstreamGreeting()
						root.SetName(name)
						root.SetNamespace(c.ns)
						root.SetLabels(map[string]string{filterEnabled: "true"})
						root.SetAnnotations(map[string]string{filterMessage: "stale", "fixture.example/untouched": "keep"})
						root.Object["spec"] = map[string]any{"message": name}
						_, err = c.greetings.Create(ctx, root, metav1.CreateOptions{})
						checkAPI(t, err)
					}
				}
				seed("initial")
				trace, front := proxyKubeconfigIntercept(t, left, true, func(r *http.Request, op string) bool {
					for _, c := range clusters {
						if op != "WATCH /api/v1/namespaces/"+c.ns+"/configmaps" {
							continue
						}
						query := r.URL.Query()
						enabled := c.ns == left.ns
						if query.Has("sendInitialEvents") || query.Has("allowWatchBookmarks") != enabled || (enabled && query.Get("allowWatchBookmarks") != "true") {
							t.Errorf("%s unexpected watch options for scoped bookmarks (enabled=%t)", op, enabled)
						}
					}
					return false
				})
				var upstream func(context.Context) error
				if binary == "upstream" {
					upstream = func(ctx context.Context) error {
						return upstreamNamespaceTransforms(ctx, front, left.ns, right.ns, mode == "kind")
					}
				}
				run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
					args := []string{"manager", "kubeconfig", "--watch", "--cache", "--share-informers", "--kubeconfig-server-options", "--http2",
						"--controller=messages,lab.example/v1,Greeting," + left.ns + "+" + right.ns + ",message",
						"--cache-value=messages,v1,ConfigMap,spec.message,metadata.managedFields[*].manager", "--default-strip-managed-fields", "--default-watch-bookmarks=false"}
					if mode == "kind" {
						args = append(args, "--queue-driver=messages,bounded-fifo,32", "--watch-bookmarks=messages,v1,ConfigMap,true", "--namespace-watch-bookmarks=messages,v1,ConfigMap,"+right.ns+",false", "--retain-managed-fields=messages,v1,ConfigMap", "--namespace-transform=messages,v1,ConfigMap,"+right.ns+",strip-managed-fields")
					} else {
						args = append(args, "--namespace-watch-bookmarks=messages,v1,ConfigMap,"+left.ns+",true", "--namespace-transform=messages,v1,ConfigMap,"+left.ns+",retain")
					}
					return left.configured(ctx, binary, args...)
				}, upstream)
				defer run.stop(t)
				check := func(name string) {
					t.Helper()
					for _, c := range clusters {
						owner := "operator-" + name
						awaitOperator(t, run, "projected "+c.ns+"/"+name, func() (bool, string) {
							root, err := c.greetings.Get(ctx, name, metav1.GetOptions{})
							checkAPI(t, err)
							annotations := root.GetAnnotations()
							value, set := annotations[filterMessage]
							if annotations["fixture.example/untouched"] != "keep" {
								t.Fatal("unrelated annotation changed")
							}
							correct := !set
							if c == left {
								correct = set && value == owner
							}
							return correct, fmt.Sprintf("annotation present=%v value=%q", set, value)
						})
						saved, err := c.admin.CoreV1().ConfigMaps(c.ns).Get(ctx, name, metav1.GetOptions{})
						checkAPI(t, err)
						if len(saved.ManagedFields) != 1 || saved.ManagedFields[0].Manager != owner {
							t.Fatal("transform changed the live object")
						}
					}
				}
				check("initial")
				seed("later")
				check("later")
				run.stop(t)
				for _, c := range clusters {
					path := "/api/v1/namespaces/" + c.ns + "/configmaps"
					if trace.count("WATCH "+path) != 1 || trace.count("GET "+path+"/initial") != 0 || trace.count("GET "+path+"/later") != 0 {
						t.Errorf("expected a single cache watch and no direct object lookup for %s", path)
					}
				}
			})
		}
	}
}
