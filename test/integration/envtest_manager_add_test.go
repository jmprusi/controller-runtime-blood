//go:build envtest

package integration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

type liveManagerTask struct {
	leader bool
	run    func(context.Context) error
}

func (r liveManagerTask) Start(ctx context.Context) error { return r.run(ctx) }
func (r liveManagerTask) NeedLeaderElection() bool        { return r.leader }

// The parent adds three independent tasks from inside Start. An all-replica
// task runs on standby, one uses the Elected notification and a third is
// gated by NeedLeaderElection. A fourth registration occurs after takeover.
func TestKubernetesManagerAddRunnable(t *testing.T) {
	cfg, _ := startControlPlane(t)
	type probe struct {
		code                       int
		body, contentType, nosniff string
	}
	expected := map[string]probe{}
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 28*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "runtime-add-"+binary,
				rbac.PolicyRule{APIGroups: []string{"coordination.k8s.io"}, Resources: []string{"leases"}, Verbs: []string{"get", "create", "update", "patch"}},
				rbac.PolicyRule{APIGroups: []string{"", "events.k8s.io"}, Resources: []string{"events"}, Verbs: []string{"create", "patch", "update"}},
			)
			const lock = "add-worker"
			leases := c.admin.CoordinationV1().Leases(c.ns)
			now := metav1.NewMicroTime(time.Now())
			peer, err := leases.Create(ctx, &coordination.Lease{
				ObjectMeta: metav1.ObjectMeta{Name: lock},
				Spec:       coordination.LeaseSpec{HolderIdentity: new("previous-holder"), LeaseDurationSeconds: new(int32(30)), LeaseTransitions: new(int32(7)), AcquireTime: &now, RenewTime: &now},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			keys := []string{"parent", "standby", "elected", "leader", "after"}
			for _, key := range keys {
				_, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: key}}, metav1.CreateOptions{})
				checkAPI(t, err)
			}
			configs := "/api/v1/namespaces/" + c.ns + "/configmaps/"
			lease := "/apis/coordination.k8s.io/v1/namespaces/" + c.ns + "/leases/" + lock
			var released atomic.Bool
			trace, front := proxyKubeconfigIntercept(t, c, true, func(_ *http.Request, op string) bool {
				if !released.Load() && strings.HasPrefix(op, "GET "+configs) && op != "GET "+configs+"parent" && op != "GET "+configs+"standby" {
					t.Errorf("unexpected standby read %s", op)
				}
				return false
			})
			addr, hc := metricsListener(t)
			defer hc.CloseIdleConnections()
			var upstream func(context.Context) error
			if binary == "upstream" {
				term, deadline, retry := 30*time.Second, 10*time.Second, time.Second
				mgr, err := manager.New(front, manager.Options{
					Metrics: metrics.Options{BindAddress: "0"}, HealthProbeBindAddress: addr,
					LeaderElection: true, LeaderElectionID: lock, LeaderElectionNamespace: c.ns,
					LeaseDuration: &term, RenewDeadline: &deadline, RetryPeriod: &retry,
				})
				checkAPI(t, err)
				checkAPI(t, mgr.AddHealthzCheck("alive", healthz.Ping))
				checkAPI(t, mgr.AddReadyzCheck("ok", healthz.Ping))
				checkAPI(t, mgr.AddReadyzCheck("changed", func(*http.Request) error { return errors.New("check failed") }))
				get := func(ctx context.Context, key string) error {
					return mgr.GetAPIReader().Get(ctx, client.ObjectKey{Namespace: c.ns, Name: key}, &core.ConfigMap{})
				}
				checkAPI(t, mgr.Add(liveManagerTask{run: func(ctx context.Context) error {
					if err := get(ctx, "parent"); err != nil {
						return err
					}
					if err := mgr.Add(liveManagerTask{leader: true, run: func(ctx context.Context) error {
						if err := get(ctx, "leader"); err != nil {
							return err
						}
						return mgr.Add(liveManagerTask{leader: true, run: func(ctx context.Context) error { return get(ctx, "after") }})
					}}); err != nil {
						return err
					}
					if err := mgr.Add(liveManagerTask{run: func(ctx context.Context) error {
						select {
						case <-mgr.Elected():
							return get(ctx, "elected")
						case <-ctx.Done():
							return nil
						}
					}}); err != nil {
						return err
					}
					return mgr.Add(liveManagerTask{run: func(ctx context.Context) error { return get(ctx, "standby") }})
				}}))
				upstream = mgr.Start
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				return c.configured(ctx, binary, "manager", "kubeconfig", "--kubeconfig-server-options", "--http2", "--watch", "--cache",
					"--controller=writer,lab.example/v1,Greeting,"+c.ns+",greeting",
					"--leader-elect", "--leader-election-id="+lock, "--leader-election-identity="+binary, "--leader-election-namespace="+c.ns,
					"--lease-duration=30", "--renew-deadline=10", "--retry-period=1",
					"--health-probe-bind-address="+addr, "--probe-compat", "--health-check=alive,ping", "--ready-check=ok,ping", "--ready-check=changed,reconciled,writer",
					"--monitor-object=parent,all,v1,ConfigMap,"+c.ns+",parent,0",
					"--monitor-after=parent,leader,leader,v1,ConfigMap,"+c.ns+",leader,0",
					"--monitor-after=parent,elected,elected,v1,ConfigMap,"+c.ns+",elected,0",
					"--monitor-after=parent,standby,all,v1,ConfigMap,"+c.ns+",standby,0",
					"--monitor-after=leader,after,leader,v1,ConfigMap,"+c.ns+",after,0")
			}, upstream)
			defer run.stop(t)
			observed := func(key string) int { return trace.count("ok GET " + configs + key) }
			awaitOperator(t, run, "dynamic task on standby", func() (bool, string) {
				return observed("standby") == 1 && trace.count("ok GET "+lease) >= 2, fmt.Sprintf("standby=%d lease=%d", observed("standby"), trace.count("ok GET "+lease))
			})
			if observed("parent") != 1 || observed("elected")+observed("leader")+observed("after") != 0 {
				t.Fatal("incorrect standby dispatch")
			}
			released.Store(true)
			peer.Spec.HolderIdentity = new("")
			peer.Spec.LeaseDurationSeconds = new(int32(1))
			_, err = leases.Update(ctx, peer, metav1.UpdateOptions{})
			checkAPI(t, err)
			awaitOperator(t, run, "elected tasks and nested addition", func() (bool, string) {
				return observed("after") == 1 && observed("elected") == 1, fmt.Sprintf("after=%d elected=%d", observed("after"), observed("elected"))
			})
			held, err := leases.Get(ctx, lock, metav1.GetOptions{})
			checkAPI(t, err)
			if held.Spec.HolderIdentity == nil || *held.Spec.HolderIdentity == "" || *held.Spec.HolderIdentity == "previous-holder" {
				t.Fatal("missing takeover")
			}
			request := func(path string) probe {
				t.Helper()
				res, err := hc.Get("http://" + addr + path)
				checkAPI(t, err)
				defer res.Body.Close()
				data, err := io.ReadAll(res.Body)
				checkAPI(t, err)
				return probe{res.StatusCode, string(data), res.Header.Get("Content-Type"), res.Header.Get("X-Content-Type-Options")}
			}
			awaitOperator(t, run, "synced readiness with an excluded check", func() (bool, string) {
				result := request("/readyz?exclude=changed")
				return result.code == 200, result.body
			})
			for _, path := range []string{"/healthz", "/healthz?verbose", "/healthz/alive", "/readyz", "/readyz?verbose&exclude=changed&exclude=missing", "/readyz?exclude=%63hanged", "/readyz/changed", "/readyz/ok"} {
				got := request(path)
				if binary == "upstream" {
					expected[path] = got
				} else if original, ok := expected[path]; ok && got != original {
					t.Errorf("%s = %+v, upstream %+v", path, got, original)
				}
				if strings.Contains(path, "readyz") && !strings.Contains(path, "exclude") && path != "/readyz/ok" {
					if got.code != 500 {
						t.Errorf("want a failed check for %s: %+v", path, got)
					}
				} else if got.code != 200 {
					t.Errorf("want a successful check for %s: %+v", path, got)
				}
			}
			run.stop(t)
			for _, key := range keys {
				if n := trace.count("GET " + configs + key); n != 1 || observed(key) != 1 {
					t.Errorf("%s read %d times, %d successes", key, n, observed(key))
				}
			}
		})
	}
}
