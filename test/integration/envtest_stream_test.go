//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

type shardKey struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Shard     uint64 `json:"shard"`
}

type streamReport struct {
	Attempts, Successes, Errors, Retries, Terminal, Exhausted int
}

func reconcileShard(ctx context.Context, reader client.Reader, writer client.Writer, key shardKey) (reconcile.Result, error) {
	var res reconcile.Result
	var cm core.ConfigMap
	if err := reader.Get(ctx, client.ObjectKey{Namespace: key.Namespace, Name: key.Name}, &cm); err != nil {
		if apierrors.IsNotFound(err) {
			return res, nil
		}
		return res, err
	}
	field := fmt.Sprintf("shard-%d", key.Shard)
	if cm.DeletionTimestamp != nil || cm.Data[field] == "ready" {
		return res, nil
	}
	patch := client.MergeFromWithOptions(cm.DeepCopy(), client.MergeFromWithOptimisticLock{})
	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	cm.Data[field] = "ready"
	return res, writer.Patch(ctx, &cm, patch)
}

// Use a channel of arbitrary values, with no Kubernetes informer, manager,
// cache or implicit read. Each partition owns one ConfigMap data entry.
func runUpstreamStream(ctx context.Context, cfg *rest.Config, jobs []shardKey) (streamReport, error) {
	api, err := client.New(cfg, client.Options{})
	if err != nil {
		return streamReport{}, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	outcomes := make(chan error, len(jobs)+4)
	apply := func(ctx context.Context, key shardKey) (res reconcile.Result, err error) {
		defer func() {
			select {
			case outcomes <- err:
			case <-ctx.Done():
			}
		}()
		return reconcileShard(ctx, api, api, key)
	}
	name := fmt.Sprintf("shards-%d", metricsRun.Add(1))
	ctl, err := controller.NewTypedUnmanaged(name, controller.TypedOptions[shardKey]{
		Reconciler: reconcile.TypedFunc[shardKey](apply), MaxConcurrentReconciles: 2,
	})
	if err != nil {
		return streamReport{}, err
	}
	events := make(chan event.TypedGenericEvent[shardKey], len(jobs))
	for _, key := range jobs {
		events <- event.TypedGenericEvent[shardKey]{Object: key}
	}
	close(events)
	err = ctl.Watch(source.TypedChannel(events, handler.TypedFuncs[shardKey, shardKey]{
		GenericFunc: func(_ context.Context, e event.TypedGenericEvent[shardKey], q workqueue.TypedRateLimitingInterface[shardKey]) {
			q.Add(e.Object)
		},
	}))
	if err != nil {
		return streamReport{}, err
	}
	done := make(chan error, 1)
	go func() { done <- ctl.Start(ctx) }()
	var report streamReport
	for report.Successes < len(jobs) {
		select {
		case err := <-done:
			return report, fmt.Errorf("controller stopped early: %v", err)
		case <-ctx.Done():
			<-done
			return report, ctx.Err()
		case err := <-outcomes:
			report.Attempts++
			if err == nil {
				report.Successes++
			} else if apierrors.IsConflict(err) {
				report.Errors++
				report.Retries++
			} else {
				cancel()
				<-done
				return report, err
			}
		}
	}
	cancel()
	return report, <-done
}

func gateShardPatches(t *testing.T, ctx context.Context, c *testCluster, path string) (*apiTrace, *rest.Config) {
	t.Helper()
	// Hold the first two patches until both have read the same version.
	// A real 409 must trigger a new GET before the losing key can commit.
	both := make(chan struct{})
	var patches atomic.Int32
	return proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
		if op == "PATCH "+path {
			switch patches.Add(1) {
			case 1:
				select {
				case <-both:
				case <-r.Context().Done():
					return true
				case <-ctx.Done():
					return true
				}
			case 2:
				close(both)
			}
		}
		return false
	})
}

func TestKubernetesTypedController(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "stream"} {
		t.Run(binary, func(t *testing.T) {
			const name = "assignments"
			c := createScopedOperator(t, cfg, "typed-"+binary, []rbac.PolicyRule{{
				APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{name}, Verbs: []string{"get", "patch"},
			}})
			c.awaitConfigMapAccess(t, "get", name)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			cms := c.admin.CoreV1().ConfigMaps(c.ns)
			original, err := cms.Create(ctx, &core.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"unrelated": "preserve"}},
				Data:       map[string]string{"unrelated": "keep", "shard-9007199254740992": "pending"},
				BinaryData: map[string][]byte{"other": {0, 255}},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			path := "/api/v1/namespaces/" + c.ns + "/configmaps/"
			trace, front := gateShardPatches(t, ctx, c, path+name)
			jobs := []shardKey{{c.ns, name, 1 << 53}, {c.ns, name, 1<<53 + 1}}
			run := func() streamReport {
				t.Helper()
				if binary == "upstream" {
					got, err := runUpstreamStream(ctx, front, jobs)
					checkAPI(t, err)
					return got
				}
				input, err := json.Marshal(jobs)
				checkAPI(t, err)
				cmd := c.configured(ctx, binary, "--kubeconfig-server-options")
				cmd.Stdin = bytes.NewReader(input)
				out, err := cmd.CombinedOutput()
				var got streamReport
				if err != nil || json.Unmarshal(out, &got) != nil {
					t.Fatalf("%v: %s", err, out)
				}
				return got
			}
			if got := run(); got != (streamReport{Attempts: 3, Successes: 2, Errors: 1, Retries: 1}) {
				t.Fatalf("conflict report: %+v", got)
			}
			updated, err := cms.Get(ctx, name, metav1.GetOptions{})
			checkAPI(t, err)
			want := map[string]string{"unrelated": "keep", "shard-9007199254740992": "ready", "shard-9007199254740993": "ready"}
			if !maps.Equal(updated.Data, want) || !maps.Equal(updated.Labels, original.Labels) || updated.UID != original.UID ||
				!maps.EqualFunc(updated.BinaryData, original.BinaryData, bytes.Equal) {
				t.Fatalf("unexpected object after conflict: %+v", updated)
			}
			if got := run(); got != (streamReport{Attempts: 2, Successes: 2}) {
				t.Fatalf("replay report: %+v", got)
			}
			replay, err := cms.Get(ctx, name, metav1.GetOptions{})
			checkAPI(t, err)
			if updated.ResourceVersion != replay.ResourceVersion {
				t.Error("replay wrote to a converged object")
			}
			for op, want := range map[string]int{
				"GET " + path + name: 5, "ok GET " + path + name: 5, "PATCH " + path + name: 3, "ok PATCH " + path + name: 2,
				"GET " + path[:len(path)-1]: 0, "WATCH " + path[:len(path)-1]: 0,
			} {
				if got := trace.count(op); got != want {
					t.Errorf("%s count %d want %d", op, got, want)
				}
			}
		})
	}
}
