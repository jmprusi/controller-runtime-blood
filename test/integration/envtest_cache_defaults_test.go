//go:build envtest

package integration

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func upstreamCacheDefaults(ctx context.Context, cfg *rest.Config, left, right string) error {
	team := func(value string) labels.Selector { return labels.SelectorFromSet(labels.Set{"team": value}) }
	except := func(name string) fields.Selector { return fields.OneTermNotEqualSelector("metadata.name", name) }
	return upstreamCacheReaders(ctx, cfg, cache.Options{
		NewInformer: listFirstInformer, DefaultLabelSelector: team("global"), DefaultFieldSelector: except("global-hide"),
		DefaultNamespaces: map[string]cache.Config{left: {}, right: {}},
		ByObject: map[client.Object]cache.ByObject{
			&core.ConfigMap{}:  {Namespaces: map[string]cache.Config{left: {}, right: {FieldSelector: except("right-hide")}}},
			upstreamGreeting(): {Label: team("kind"), Field: except("kind-hide"), Namespaces: map[string]cache.Config{left: {}, right: {LabelSelector: team("local")}}},
		},
	})
}

func upstreamCacheReaders(ctx context.Context, cfg *rest.Config, options cache.Options) error {
	mgr, err := manager.New(cfg, manager.Options{
		Metrics: metrics.Options{BindAddress: "0"}, HealthProbeBindAddress: "0",
		Cache: options,
	})
	if err != nil {
		return err
	}
	for name, obj := range map[string]client.Object{"maps": &core.ConfigMap{}, "roots": upstreamGreeting()} {
		err = builder.ControllerManagedBy(mgr).Named(name).For(obj).WithOptions(controller.Options{SkipNameValidation: new(true)}).
			Complete(reconcile.Func(func(ctx context.Context, key reconcile.Request) (reconcile.Result, error) {
				return reconcile.Result{}, client.IgnoreNotFound(mgr.GetAPIReader().Get(ctx, key.NamespacedName, obj.DeepCopyObject().(client.Object)))
			}))
		if err != nil {
			return err
		}
	}
	return mgr.Start(ctx)
}

// Compare actual informer queries and the keys they deliver. A named GET is
// the only action of these controllers and must never carry cache selectors.
func TestKubernetesCacheDefaults(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			left, right := pairedNamespaces(t, cfg, "-defaults-"+binary)
			ctx, cancel := context.WithTimeout(t.Context(), 28*time.Second)
			defer cancel()
			type feed struct {
				c                              *testCluster
				path, team, excluded, included string
				config                         bool
			}
			feeds := []feed{
				{left, "/api/v1/namespaces/" + left.ns + "/configmaps", "global", "global-hide", "right-hide", true},
				{right, "/api/v1/namespaces/" + right.ns + "/configmaps", "global", "right-hide", "global-hide", true},
				{left, "/apis/lab.example/v1/namespaces/" + left.ns + "/greetings", "kind", "kind-hide", "global-hide", false},
				{right, "/apis/lab.example/v1/namespaces/" + right.ns + "/greetings", "local", "kind-hide", "global-hide", false},
			}
			seed := func(f feed, name, team string) {
				t.Helper()
				l := map[string]string{"team": team}
				if f.config {
					_, err := f.c.admin.CoreV1().ConfigMaps(f.c.ns).Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: l}}, metav1.CreateOptions{})
					checkAPI(t, err)
					return
				}
				g := upstreamGreeting()
				g.SetName(name)
				g.SetNamespace(f.c.ns)
				g.SetLabels(l)
				g.Object["spec"] = map[string]any{"message": name}
				_, err := f.c.greetings.Create(ctx, g, metav1.CreateOptions{})
				checkAPI(t, err)
			}
			for _, f := range feeds {
				seed(f, "initial", f.team)
				seed(f, f.excluded, f.team)
				seed(f, f.included, f.team)
				seed(f, "other", "unselected")
			}
			trace, front := proxyKubeconfigIntercept(t, left, true, func(r *http.Request, op string) bool {
				q := r.URL.Query()
				for _, f := range feeds {
					if op == "GET "+f.path || op == "WATCH "+f.path {
						if len(q["labelSelector"]) != 1 || q.Get("labelSelector") != "team="+f.team || len(q["fieldSelector"]) != 1 || q.Get("fieldSelector") != "metadata.name!="+f.excluded || q.Has("sendInitialEvents") {
							t.Errorf("%s unexpected cache query %v", op, q)
						}
						return false
					}
				}
				if q.Has("labelSelector") || q.Has("fieldSelector") || strings.HasPrefix(op, "WATCH ") {
					t.Errorf("unexpected filtered or streaming request %s", op)
				}
				return false
			})
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return upstreamCacheDefaults(ctx, front, left.ns, right.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				scope := left.ns + "+" + right.ns
				return left.configured(ctx, binary, "manager", "kubeconfig", "--watch", "--cache", "--share-informers", "--kubeconfig-server-options", "--http2",
					"--controller=maps,v1,ConfigMap,"+scope+",requests", "--controller=roots,lab.example/v1,Greeting,"+scope+",requests",
					"--default-label-selector=team=global", "--default-field-selector=metadata.name!=global-hide",
					"--namespace-field-selector=maps,v1,ConfigMap,"+right.ns+",metadata.name!=right-hide",
					"--watch-label-selector=roots,lab.example/v1,Greeting,team=kind", "--watch-field-selector=roots,lab.example/v1,Greeting,metadata.name!=kind-hide",
					"--namespace-label-selector=roots,lab.example/v1,Greeting,"+right.ns+",team=local")
			}, upstream)
			defer run.stop(t)
			wait := func(f feed, name string) {
				t.Helper()
				awaitOperator(t, run, "cache delivery "+f.path+"/"+name, func() (bool, string) {
					watches, gets := trace.count("WATCH "+f.path), trace.count("ok GET "+f.path+"/"+name)
					return watches > 0 && gets > 0, fmt.Sprintf("watches=%d object GETs=%d", watches, gets)
				})
			}
			for _, f := range feeds {
				wait(f, "initial")
				wait(f, f.included)
			}
			for _, f := range feeds {
				seed(f, "late-excluded", "unselected")
				seed(f, "later", f.team)
			}
			for _, f := range feeds {
				wait(f, "later")
			}
			run.stop(t)
			for _, f := range feeds {
				if trace.count("GET "+f.path) != 1 || trace.count("WATCH "+f.path) != 1 {
					t.Errorf("expected exactly one LIST and WATCH of %s", f.path)
				}
				for name, want := range map[string]int{"initial": 1, f.included: 1, "later": 1, f.excluded: 0, "other": 0, "late-excluded": 0} {
					if got := trace.count("GET " + f.path + "/" + name); got != want {
						t.Errorf("direct GET %s/%s count %d want %d", f.path, name, got, want)
					}
				}
			}
		})
	}
}
