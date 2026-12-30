//go:build envtest

package integration

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"slices"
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

const (
	filterEnabled = "mirror.blood.dev/enabled"
	filterMessage = "mirror.blood.dev/message"
)

// Build the source masks with upstream ByObject.Namespaces. Both projects
// receive the same filters and scoped credentials through their public CLIs.
func upstreamNamespaceFilters(ctx context.Context, cfg *rest.Config, blue, gold string) error {
	selected := func(team, excluded string) cache.Config {
		return cache.Config{
			LabelSelector: labels.SelectorFromSet(labels.Set{filterEnabled: "true", "team": team}),
			FieldSelector: fields.OneTermNotEqualSelector("metadata.name", excluded),
		}
	}
	mgr, err := manager.New(cfg, manager.Options{
		HealthProbeBindAddress: "0", Metrics: metrics.Options{BindAddress: "0"},
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&core.ConfigMap{}: {
				Namespaces: map[string]cache.Config{
					blue: selected("blue", "hold-left"), gold: selected("gold", "hold-right"),
				},
				Transform: cache.TransformStripManagedFields(),
			},
		}},
	})
	if err != nil {
		return err
	}
	repeat := true
	err = builder.ControllerManagedBy(mgr).Named("scoped-configs").For(&core.ConfigMap{}).
		WithOptions(controller.Options{SkipNameValidation: &repeat}).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			var obj core.ConfigMap
			c := mgr.GetClient()
			if err := c.Get(ctx, req.NamespacedName, &obj); err != nil {
				return reconcile.Result{}, client.IgnoreNotFound(err)
			}
			if obj.Annotations[filterMessage] == obj.Data["message"] {
				return reconcile.Result{}, nil
			}
			before := obj.DeepCopy()
			if obj.Annotations == nil {
				obj.Annotations = map[string]string{}
			}
			obj.Annotations[filterMessage] = obj.Data["message"]
			return reconcile.Result{}, c.Patch(ctx, &obj, upstreamPatch(before))
		}))
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

func TestKubernetesNamespaceFilters(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			left, right := pairedNamespaces(t, cfg, "-filters-"+binary)
			exerciseNamespaceFilters(t, binary, left, right, false)
		})
	}
}

// One namespaced cache overrides the settings of the global fallback.
// An additional selector on the global feed makes the two sets disjoint.
func TestKubernetesWildcardNamespaceFilters(t *testing.T) {
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			// A global list also returns previously created test rows.
			// Isolate each run so every implementation sees the same keys.
			cfg, _ := startControlPlane(t)
			left, right := watchAcrossNamespaces(t, cfg)
			exerciseNamespaceFilters(t, binary, left, right, true)
		})
	}
}

func wildcardFilterProxy(t *testing.T, left, right *testCluster) (*apiTrace, *rest.Config) {
	t.Helper()
	return proxyKubeconfigIntercept(t, left, true, func(r *http.Request, op string) bool {
		if !strings.HasSuffix(op, "/configmaps") {
			return false
		}
		var team string
		var wantFields []string
		switch op {
		case "WATCH /api/v1/configmaps", "GET /api/v1/configmaps":
			team = "blue"
			wantFields = []string{"metadata.name!=hold-left", "metadata.namespace!=" + right.ns}
		case "WATCH /api/v1/namespaces/" + right.ns + "/configmaps", "GET /api/v1/namespaces/" + right.ns + "/configmaps":
			team = "gold"
			wantFields = []string{"metadata.name!=hold-right"}
		default:
			t.Errorf("unexpected collection access: %s", op)
			return false
		}
		gotFields := strings.Split(r.URL.Query().Get("fieldSelector"), ",")
		gotLabels := strings.Split(r.URL.Query().Get("labelSelector"), ",")
		slices.Sort(gotFields)
		slices.Sort(gotLabels)
		if !slices.Equal(gotFields, wantFields) || !slices.Equal(gotLabels, []string{filterEnabled + "=true", "team=" + team}) {
			t.Errorf("wrong selectors on %s: labels %q fields %q", op, gotLabels, gotFields)
		}
		return false
	})
}

func exerciseNamespaceFilters(t *testing.T, binary string, left, right *testCluster, wildcard bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	type sample struct {
		obj      *core.ConfigMap
		selected bool
	}
	var cases []*sample
	for _, cluster := range []*testCluster{left, right} {
		team, other := "blue", "gold"
		if cluster == right {
			team, other = other, team
		}
		for _, name := range []string{"same", "hold-left", "hold-right", "turn", "disabled"} {
			filters := map[string]string{filterEnabled: "true", "team": team}
			if name == "turn" {
				filters["team"] = other
			}
			if name == "disabled" {
				delete(filters, filterEnabled)
			}
			obj, err := cluster.admin.CoreV1().ConfigMaps(cluster.ns).Create(ctx, &core.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: name, Labels: filters, Annotations: map[string]string{"other.example/keep": "ours"}},
				Data:       map[string]string{"message": cluster.ns + "-" + name},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			selected := name == "same" || name == "hold-left" && cluster == right || name == "hold-right" && cluster == left
			cases = append(cases, &sample{obj, selected})
		}
	}
	var upstream func(context.Context) error
	var trace *apiTrace
	cfg, blue, scope := left.cfg, left.ns, left.ns+"+"+right.ns
	if wildcard {
		trace, cfg = wildcardFilterProxy(t, left, right)
		blue, scope = cache.AllNamespaces, "*"
	}
	if binary == "upstream" {
		upstream = func(ctx context.Context) error { return upstreamNamespaceFilters(ctx, cfg, blue, right.ns) }
	}
	run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
		args := []string{"--watch", "--cache", "--share-informers", "--watch-list",
			"--controller=messages,v1,ConfigMap," + scope + ",message", "--strip-managed-fields=messages,v1,ConfigMap"}
		if wildcard {
			args = append(args, "--kubeconfig-server-options", "--http2",
				"--watch-label-selector=messages,v1,ConfigMap,team=gold",
				"--watch-field-selector=messages,v1,ConfigMap,metadata.name!=hold-right",
				"--namespace-label-selector=messages,v1,ConfigMap,*,team=blue",
				"--namespace-field-selector=messages,v1,ConfigMap,*,metadata.name!=hold-left",
				"--namespace-field-selector=messages,v1,ConfigMap,"+right.ns+",metadata.name!=hold-right")
			return left.configured(ctx, binary, append([]string{"manager", "kubeconfig"}, args...)...)
		}
		args = append(args,
			"--watch-label-selector=messages,v1,ConfigMap,team=blue",
			"--watch-field-selector=messages,v1,ConfigMap,metadata.name!=hold-left",
			"--namespace-label-selector=messages,v1,ConfigMap,"+right.ns+",team=gold",
			"--namespace-field-selector=messages,v1,ConfigMap,"+right.ns+",metadata.name!=hold-right")
		return left.command(ctx, binary, append([]string{"manager", "in-cluster"}, args...)...)
	}, upstream)
	defer run.stop(t)
	assertState := func(phase string) {
		t.Helper()
		awaitOperator(t, run, phase, func() (bool, string) {
			for _, tc := range cases {
				old := tc.obj
				got, err := left.admin.CoreV1().ConfigMaps(old.Namespace).Get(ctx, old.Name, metav1.GetOptions{})
				checkAPI(t, err)
				if got.UID != old.UID || got.Annotations["other.example/keep"] != "ours" || got.Data["message"] != old.Data["message"] {
					t.Fatalf("unowned data changed on %s/%s", old.Namespace, old.Name)
				}
				if !tc.selected && got.ResourceVersion != old.ResourceVersion {
					t.Fatalf("excluded key was modified in %s: %s/%s, %v", phase, old.Namespace, old.Name, got.Annotations)
				}
				if tc.selected && got.Annotations[filterMessage] != got.Data["message"] {
					return false, fmt.Sprintf("waiting for %s/%s: %v", old.Namespace, old.Name, got.Annotations)
				}
				tc.obj = got
			}
			return true, ""
		})
	}
	assertState("initial snapshot")
	// Leave the selected set on one key in each namespace and
	// enter on another. Changes to the latter act as stream barriers.
	for _, tc := range cases {
		obj := tc.obj
		if obj.Name != "turn" && obj.Name != "same" {
			continue
		}
		if obj.Labels["team"] == "blue" {
			obj.Labels["team"] = "gold"
		} else {
			obj.Labels["team"] = "blue"
		}
		obj.Data["message"] += "-second"
		next, err := left.admin.CoreV1().ConfigMaps(obj.Namespace).Update(ctx, obj, metav1.UpdateOptions{})
		checkAPI(t, err)
		tc.obj, tc.selected = next, !tc.selected
	}
	assertState("watch membership change")
	run.stop(t)
	if trace != nil {
		for _, path := range []string{"/api/v1/configmaps", "/api/v1/namespaces/" + right.ns + "/configmaps"} {
			if n := trace.count("WATCH " + path); n != 1 {
				t.Fatalf("%d watches for %s", n, path)
			}
		}
		for _, x := range cases {
			path := "/api/v1/namespaces/" + x.obj.Namespace + "/configmaps/" + x.obj.Name
			if count := trace.count("PATCH " + path); count > 1 {
				t.Fatalf("duplicate reconciliation for %s: %d writes", path, count)
			}
		}
	}
	for _, tc := range cases {
		if tc.selected {
			continue
		}
		got, err := left.admin.CoreV1().ConfigMaps(tc.obj.Namespace).Get(ctx, tc.obj.Name, metav1.GetOptions{})
		checkAPI(t, err)
		if got.ResourceVersion != tc.obj.ResourceVersion {
			t.Fatalf("late write to filtered key %s/%s", got.Namespace, got.Name)
		}
	}
}
