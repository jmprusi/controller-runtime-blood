//go:build envtest

package integration

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// Stop inside the application without a process signal. The leader-only
// task has a real, authenticated HTTP/2 request in flight when cancellation
// arrives. Returning successfully requires shutting it down and releasing
// the same Lease before its normal 30s duration elapses.
func TestKubernetesManagerStop(t *testing.T) {
	cfg, _ := startControlPlane(t)
	const lock = "stop-worker"
	const budget = 1800 * time.Millisecond
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "stop-"+binary,
				rbac.PolicyRule{APIGroups: []string{"coordination.k8s.io"}, Resources: []string{"leases"}, Verbs: []string{"get", "create", "update", "patch"}},
				rbac.PolicyRule{APIGroups: []string{"", "events.k8s.io"}, Resources: []string{"events"}, Verbs: []string{"create", "patch", "update"}})
			leases := c.admin.CoordinationV1().Leases(c.ns)
			path := "GET /api/v1/namespaces/" + c.ns + "/configmaps/blocked"
			active, joined := make(chan struct{}), make(chan struct{})
			begin := sync.OnceFunc(func() { close(active) })
			end := sync.OnceFunc(func() { close(joined) })
			trace, front := proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
				if op != path {
					return false
				}
				begin()
				select {
				case <-r.Context().Done():
					end()
				case <-ctx.Done():
				}
				return true
			})
			var upstream func(context.Context) error
			if binary == "upstream" {
				term, renew, retry := 30*time.Second, 10*time.Second, 2*time.Second
				mgr, err := manager.New(front, manager.Options{LeaderElection: true, LeaderElectionID: lock, LeaderElectionNamespace: c.ns,
					LeaderElectionReleaseOnCancel: true, LeaseDuration: &term, RenewDeadline: &renew, RetryPeriod: &retry,
					HealthProbeBindAddress: "0", Metrics: metrics.Options{BindAddress: "0"}})
				checkAPI(t, err)
				checkAPI(t, mgr.Add(liveManagerTask{leader: true, run: func(ctx context.Context) error {
					err := mgr.GetAPIReader().Get(ctx, client.ObjectKey{Namespace: c.ns, Name: "blocked"}, &core.ConfigMap{})
					if ctx.Err() != nil {
						return nil
					}
					return err
				}}))
				upstream = func(parent context.Context) error {
					ctx, stop := context.WithCancel(parent)
					defer stop()
					timer := time.AfterFunc(budget, stop)
					defer timer.Stop()
					return mgr.Start(ctx)
				}
			}
			start := time.Now()
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				return c.configured(ctx, binary, "manager", "kubeconfig", "--kubeconfig-server-options", "--http2", "--watch", "--cache",
					"--controller=writer,lab.example/v1,Greeting,"+c.ns+",greeting",
					"--leader-elect", "--leader-election-id="+lock, "--leader-election-identity="+binary, "--leader-election-namespace="+c.ns,
					"--lease-duration=30", "--renew-deadline=10", "--retry-period=2", "--leader-election-release-on-cancel",
					"--monitor-object=blocked,leader,v1,ConfigMap,"+c.ns+",blocked,0",
					fmt.Sprintf("--stop-after-ms=%d", budget.Milliseconds()))
			}, upstream)
			defer run.stop(t) // fallback only if a check fails before exit
			select {
			case <-active:
			case <-run.done:
				t.Fatalf("manager stopped before starting the leader task: %v %s", run.err, run.out.String())
			case <-ctx.Done():
				t.Fatal("leader task did not start")
			}
			held, err := leases.Get(ctx, lock, metav1.GetOptions{})
			checkAPI(t, err)
			if held.Spec.HolderIdentity == nil || *held.Spec.HolderIdentity == "" {
				t.Fatal("task ran without holding the lease")
			}
			select {
			case <-run.done:
				if run.err != nil {
					t.Fatalf("programmatic stop: %v %s", run.err, run.out.String())
				}
			case <-time.After(budget + 4*time.Second):
				t.Fatal("application stop did not join the manager")
			}
			if elapsed := time.Since(start); elapsed < budget-25*time.Millisecond {
				t.Fatalf("early stop after %s", elapsed)
			}
			select {
			case <-joined:
			case <-time.After(2 * time.Second):
				t.Fatal("blocked HTTP/2 request was left open")
			}
			// client-go emits acquisition and release Events asynchronously.
			// Keep the TLS gateway alive until the release record is stored.
			if upstream != nil {
				ticks := time.NewTicker(20 * time.Millisecond)
				defer ticks.Stop()
				for {
					events, err := c.admin.CoreV1().Events(c.ns).List(ctx, metav1.ListOptions{})
					checkAPI(t, err)
					seen := false
					for _, event := range events.Items {
						if event.InvolvedObject.UID == held.UID && event.Reason == "LeaderElection" && strings.HasSuffix(event.Message, "stopped leading") {
							seen = true
							break
						}
					}
					if seen {
						break
					}
					select {
					case <-ctx.Done():
						t.Fatal("missing release event")
					case <-ticks.C:
					}
				}
			}
			released, err := leases.Get(ctx, lock, metav1.GetOptions{})
			checkAPI(t, err)
			if released.UID != held.UID || released.Spec.HolderIdentity == nil || *released.Spec.HolderIdentity != "" ||
				released.Spec.LeaseDurationSeconds == nil || *released.Spec.LeaseDurationSeconds != 1 || trace.count(path) != 1 {
				t.Fatalf("unexpected handoff: %+v, %d task invocations", released.Spec, trace.count(path))
			}
		})
	}
}
