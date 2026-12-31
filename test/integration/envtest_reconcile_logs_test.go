//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"os/exec"
	"testing"
	"time"

	"github.com/go-logr/logr"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func testReconcileLogger(out *bytes.Buffer) logr.Logger {
	return logr.FromSlogHandler(slog.NewJSONHandler(out, nil)).WithValues("region", "test")
}

func loggedUpstream(ctx context.Context, cfg *rest.Config, ns string, out *bytes.Buffer) error {
	logger := testReconcileLogger(out)
	m, err := manager.New(cfg, manager.Options{Logger: logger, HealthProbeBindAddress: "0", Metrics: metrics.Options{BindAddress: "0"},
		Cache:  cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
		Client: client.Options{Cache: &client.CacheOptions{Unstructured: true}}})
	if err != nil {
		return err
	}
	inner := &upstreamReconciler{Client: m.GetClient(), live: m.GetAPIReader()}
	repeated := true
	err = builder.ControllerManagedBy(m).Named("greetings").For(upstreamGreeting()).
		Watches(&core.ConfigMap{}, &handler.EnqueueRequestForObject{}).
		WithOptions(controller.Options{MaxConcurrentReconciles: 4, SkipNameValidation: &repeated}).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			ctrllog.FromContext(ctx).Info("greeting-reconcile", "applicationID", controller.ReconcileIDFromContext(ctx))
			return inner.Reconcile(ctx, req)
		}))
	if err != nil {
		return err
	}
	return m.Start(ctx)
}

// Compare the request context visible to the application. Worker timings,
// log layouts, IDs and number of redundant informer callbacks can differ.
func TestKubernetesReconcileLogs(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		t.Run(binary, func(t *testing.T) {
			for _, mode := range []string{"default", "resource"} {
				t.Run(mode, func(t *testing.T) {
					testReconcileLogContext(t, cfg, binary, mode)
				})
			}
		})
	}
}

func testReconcileLogContext(t *testing.T, cfg *rest.Config, binary, mode string) {
	const secret = "payload-must-not-appear-in-the-logs"
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	c := provisionOperator(t, cfg, "logging-"+binary+"-"+mode)
	names := []string{"alpha", "beta", "gamma", "delta"}
	for _, name := range names {
		obj := upstreamGreeting()
		obj.SetName(name)
		obj.SetNamespace(c.ns)
		obj.Object["spec"] = map[string]any{"message": secret}
		_, err := c.greetings.Create(ctx, obj, metav1.CreateOptions{})
		checkAPI(t, err)
	}
	var records bytes.Buffer
	var upstream func(context.Context) error
	if binary == "upstream" {
		upstream = func(ctx context.Context) error { return loggedUpstream(ctx, c.cfg, c.ns, &records) }
	}
	args := []string{"kubeconfig", c.ns, "--watch", "--conditions", "--workers=4", "--log-reconciles", "--log-field=region=test"}
	wantFields := map[string]string{"region": "test"}
	if mode == "resource" {
		args = append(args, "--log-constructor=greetings,resource")
		wantFields["controllerGroup"] = "lab.example"
		wantFields["controllerKind"] = "Greeting"
	}
	if binary != "greeting" {
		args = append([]string{"operator"}, args...)
	}
	run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.configured(ctx, binary, args...) }, upstream)
	defer run.stop(t)
	for round := 1; round <= 2; round++ {
		for _, name := range names {
			if round == 2 {
				_, err := c.greetings.Patch(ctx, name, types.MergePatchType, []byte(`{"spec":{"message":"revised"}}`), metav1.PatchOptions{})
				checkAPI(t, err)
			}
			awaitOperator(t, run, "logged reconcile", func() (bool, string) {
				obj, err := c.greetings.Get(ctx, name, metav1.GetOptions{})
				checkAPI(t, err)
				ready, _, _ := unstructured.NestedBool(obj.Object, "status", "ready")
				gen, _, _ := unstructured.NestedInt64(obj.Object, "status", "observedGeneration")
				return ready && gen == int64(round), fmt.Sprintf("%s has observed generation %d", name, gen)
			})
		}
	}
	run.stop(t)
	data := run.out.Bytes()
	if upstream != nil {
		data = records.Bytes()
	}
	if len(data) == 0 || bytes.Contains(data, []byte(secret)) || bytes.Contains(data, []byte(c.cfg.BearerToken)) {
		t.Fatal("empty logs or object/credential disclosure")
	}
	ids, started := map[string]bool{}, map[string]string{}
	apps := map[string]int{}
	for line := range bytes.SplitSeq(bytes.TrimSpace(data), []byte{'\n'}) {
		var entry struct {
			Msg, Message, Event, Controller, Namespace, Name, ReconcileID, ApplicationID, Region string
			ControllerGroup, ControllerKind                                                      string
			Fields                                                                               map[string]string
		}
		checkAPI(t, json.Unmarshal(line, &entry))
		if upstream != nil {
			if entry.Msg != "greeting-reconcile" {
				continue
			}
			if entry.ApplicationID != entry.ReconcileID {
				t.Fatal("context ID does not match logger ID")
			}
			if mode == "resource" && (entry.ControllerGroup != wantFields["controllerGroup"] || entry.ControllerKind != wantFields["controllerKind"]) {
				t.Fatal("upstream application logger lost the controller group or kind")
			}
		} else {
			if !maps.Equal(entry.Fields, wantFields) {
				t.Fatalf("unexpected fields on %q record for %s logger", entry.Event, mode)
			}
			switch entry.Event {
			case "start":
				started[entry.ReconcileID] = entry.Name
				continue
			case "finish":
				delete(started, entry.ReconcileID)
				continue
			case "application":
				if entry.Message != "greeting-reconcile" || started[entry.ReconcileID] != entry.Name {
					t.Fatal("unmatched application event")
				}
				entry.Region = entry.Fields["region"]
			default:
				t.Fatalf("unrecognized reconcile record %q", entry.Event)
			}
		}
		if entry.Controller != "greetings" || entry.Region != "test" || entry.Namespace != c.ns || entry.Name == "" || entry.ReconcileID == "" || ids[entry.ReconcileID] {
			t.Fatalf("missing fields or reused ID: controller=%s region=%s namespace=%s name=%s id=%s", entry.Controller, entry.Region, entry.Namespace, entry.Name, entry.ReconcileID)
		}
		ids[entry.ReconcileID] = true
		apps[entry.Name]++
	}
	if len(apps) != len(names) {
		t.Fatalf("logged unexpected keys: %v", apps)
	}
	for _, name := range names {
		if apps[name] < 2 {
			t.Fatalf("expected a fresh attempt ID after changes to %s, got %v", name, apps)
		}
	}
}
