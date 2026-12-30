//go:build envtest

package integration

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

var errLateRejected = errors.New("late source rejected")

type lateStream struct {
	name, ns string
	input    chan string
	jobs     *sync.WaitGroup
}

var _ source.SyncingSource = (*lateStream)(nil)

func (s *lateStream) Start(ctx context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	if ctx.Value(fanoutContextKey{}) != s.ns {
		return errors.New("source lost the base context")
	}
	if s.name == "bad" {
		return errLateRejected
	}
	emit := func(key string) {
		q.Add(reconcile.Request{NamespacedName: client.ObjectKey{Namespace: s.ns, Name: s.name + "-" + key}})
	}
	emit("attached")
	s.jobs.Go(func() {
		for {
			select {
			case <-ctx.Done():
				return
			case key := <-s.input:
				emit(key)
			}
		}
	})
	return nil
}

// A source attached to an already running controller has no startup barrier.
func (s *lateStream) WaitForSync(context.Context) error {
	return errors.New("late source was asked to sync")
}

func runUpstreamLateSource(ctx context.Context, cfg *rest.Config, ns string) error {
	mgr, err := newSourceManager(cfg, ns)
	if err != nil {
		return err
	}
	var jobs sync.WaitGroup
	defer jobs.Wait()
	var main controller.Controller
	inputs := map[string]chan string{"a": make(chan string, 1), "b": make(chan string, 1)}
	for _, name := range []string{"main", "peer"} {
		b := builder.ControllerManagedBy(mgr).Named(name).For(&core.ConfigMap{}).
			WithOptions(controller.Options{SkipNameValidation: new(true), MaxConcurrentReconciles: 1})
		ctrl, err := b.Build(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			if name == "main" {
				if id, ok := strings.CutPrefix(req.Name, "attach-"); ok {
					err := main.Watch(&lateStream{id, ns, inputs[id], &jobs})
					if (id == "bad" && !errors.Is(err, errLateRejected)) || (id != "bad" && err != nil) {
						return reconcile.Result{}, fmt.Errorf("unexpected late start for %q: %v", id, err)
					}
				}
				if key, ok := strings.CutPrefix(req.Name, "send-"); ok {
					id, action, _ := strings.Cut(key, "-")
					select {
					case inputs[id] <- action:
					case <-ctx.Done():
						return reconcile.Result{}, ctx.Err()
					}
				}
			}
			key := client.ObjectKey{Namespace: req.Namespace, Name: name + "-" + req.Name}
			return reconcile.Result{}, client.IgnoreNotFound(mgr.GetAPIReader().Get(ctx, key, &core.ConfigMap{}))
		}))
		if err != nil {
			return err
		}
		if name == "main" {
			main = ctrl
		}
	}
	return mgr.Start(ctx)
}

// Attach two independent sources from inside reconcile, with a rejected
// Start between them. The primary informer is shared by both controllers.
// Only the main queue should receive raw events, including after rejection.
func TestKubernetesLateSource(t *testing.T) {
	exerciseLateSources(t, "late-source", runUpstreamLateSource, func(create func(string, ...string)) {
		create("started")
		create("attach-a", "main-a-attached")
		create("attach-bad")
		create("send-a-first", "main-a-first")
		create("attach-b", "main-b-attached")
		create("send-b-second", "main-b-second")
		create("send-a-third", "main-a-third")
	})
}

func exerciseLateSources(t *testing.T, mode string, serve func(context.Context, *rest.Config, string) error, scenario func(func(string, ...string))) {
	t.Helper()
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, mode+"-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch"}},
			})
			roots := "/api/v1/namespaces/" + c.ns + "/configmaps"
			trace, front := proxyKubeconfigProtocol(t, c, true)
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return serve(ctx, front, c.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := c.configured(ctx, binary, "--"+mode)
				cmd.Stdin = strings.NewReader(c.ns)
				return cmd
			}, upstream)
			defer run.stop(t)
			expect, seen, want := requestChecks(t, run, trace, roots)
			create := func(name string, extra ...string) {
				t.Helper()
				_, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"watched": "yes"}},
				}, metav1.CreateOptions{})
				checkAPI(t, err)
				expect(append([]string{"main-" + name, "peer-" + name}, extra...)...)
			}
			defer func() {
				if t.Failed() {
					trace.Lock()
					t.Logf("late-source requests %v", trace.counts)
					trace.Unlock()
				}
			}()
			scenario(create)
			awaitMissingMarkerReplies(t, run, trace, roots, want)
			run.stop(t)
			if n := trace.count("WATCH " + roots); n != 1 || !maps.Equal(seen(), want) {
				t.Fatalf("watches=%d requests=%v want=%v", n, seen(), want)
			}
		})
	}
}
