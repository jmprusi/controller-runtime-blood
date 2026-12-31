//go:build offline

package integration

import (
	"context"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type defaultsManager struct {
	*builderManager
	defaults config.Controller
}

func (m *defaultsManager) GetControllerOptions() config.Controller { return m.defaults }

// Observe the configured worker limit from the public metrics registry and
// the attempt deadline from the callback. Neither needs a timing race between
// workers or access to the upstream controller's private implementation.
func TestControllerDefaults(t *testing.T) {
	for _, tc := range []struct {
		name                                           string
		root                                           client.Object
		fallback                                       int
		byKind                                         map[string]int
		workers                                        int
		want                                           int
		managerTimeout, controllerTimeout, wantTimeout time.Duration
	}{
		{"unset", &core.ConfigMap{}, 0, nil, 0, 1, 0, 0, 0},
		{"manager", &core.ConfigMap{}, 3, nil, 0, 3, time.Minute, 0, time.Minute},
		{"core", &core.ConfigMap{}, 3, map[string]int{"ConfigMap": 2}, 0, 2, time.Minute, 10 * time.Second, 10 * time.Second},
		{"group", &apps.ReplicaSet{}, 3, map[string]int{"ReplicaSet.apps": 4}, 0, 4, 0, 30 * time.Second, 30 * time.Second},
		{"other-group", &apps.ReplicaSet{}, 3, map[string]int{"ReplicaSet": 4, "ReplicaSet.sample.dev": 5}, 0, 3, 0, 0, 0},
		{"disabled-entry", &apps.ReplicaSet{}, 2, map[string]int{"ReplicaSet.apps": 0}, 0, 2, 0, 0, 0},
		{"explicit-one", &apps.ReplicaSet{}, 2, map[string]int{"ReplicaSet.apps": 4}, 1, 1, time.Minute, 0, time.Minute},
		{"explicit-many", &core.ConfigMap{}, 2, map[string]int{"ConfigMap": 3}, 4, 4, 0, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := newBuilderManager(t)
			if err := apps.AddToScheme(base.scheme); err != nil {
				t.Fatal(err)
			}
			m := &defaultsManager{base, base.GetControllerOptions()}
			m.defaults.MaxConcurrentReconciles = tc.fallback
			m.defaults.GroupKindConcurrency = tc.byKind
			m.defaults.ReconciliationTimeout = tc.managerTimeout
			name := "policy-" + tc.name
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			observed := make(chan time.Time, 1)
			err := builder.ControllerManagedBy(m).Named(name).For(tc.root).WithOptions(controller.Options{
				MaxConcurrentReconciles: tc.workers, ReconciliationTimeout: tc.controllerTimeout,
			}).Complete(reconcile.Func(func(ctx context.Context, _ reconcile.Request) (reconcile.Result, error) {
				deadline, _ := ctx.Deadline()
				observed <- deadline
				return reconcile.Result{}, nil
			}))
			if err != nil || len(m.added) != 1 {
				t.Fatalf("registration failed: %v, %d added", err, len(m.added))
			}
			done := make(chan error, 1)
			go func() { done <- m.added[0].Start(ctx) }()
			defer func() {
				cancel()
				select {
				case err := <-done:
					if err != nil {
						t.Error(err)
					}
				case <-time.After(5 * time.Second):
					t.Error("controller did not stop")
				}
			}()
			var informer *observedInformer
			select {
			case informer = <-m.cache.ready:
			case <-time.After(5 * time.Second):
				t.Fatal("no informer")
			}
			obj := tc.root.DeepCopyObject().(client.Object)
			obj.SetName("item")
			obj.SetNamespace("dev")
			earliest := time.Now().Add(tc.wantTimeout)
			informer.Add(obj)
			select {
			case got := <-observed:
				if tc.wantTimeout == 0 && !got.IsZero() || tc.wantTimeout > 0 && (got.Before(earliest) || got.After(time.Now().Add(tc.wantTimeout))) {
					t.Fatalf("deadline %v does not match %v", got, tc.wantTimeout)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("no callback")
			}
			all, err := metrics.Registry.Gather()
			if err != nil {
				t.Fatal(err)
			}
			for _, family := range all {
				if family.GetName() != "controller_runtime_max_concurrent_reconciles" {
					continue
				}
				for _, metric := range family.Metric {
					for _, label := range metric.Label {
						if label.GetName() == "controller" && label.GetValue() == name {
							if got := metric.GetGauge().GetValue(); got != float64(tc.want) {
								t.Fatalf("workers = %v, want %d", got, tc.want)
							}
							return
						}
					}
				}
			}
			t.Fatalf("missing worker limit metric for %s", name)
		})
	}
}
