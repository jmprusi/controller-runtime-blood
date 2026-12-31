//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"sigs.k8s.io/controller-runtime/pkg/leaderelection"
	fake "sigs.k8s.io/controller-runtime/pkg/leaderelection/fake"
)

type fakeElectionReport struct {
	Blocked, Worked, Lost, Retained bool
}

// The upstream fake starts with a record. Observe an actual failed update
// before unblocking the manager. The test never mutates the cached record.
type observedElectionLock struct {
	fake.ControllableResourceLockInterface
	denied atomic.Int32
	first  chan struct{}
}

func (l *observedElectionLock) Update(ctx context.Context, record resourcelock.LeaderElectionRecord) error {
	err := l.ControllableResourceLockInterface.Update(ctx, record)
	if err != nil && l.denied.Add(1) == 1 {
		close(l.first)
	}
	return err
}

func upstreamFakeElection(t *testing.T, parent context.Context, cfg *rest.Config, ns string) fakeElectionReport {
	t.Helper()
	raw, err := fake.NewResourceLock(cfg, nil, leaderelection.Options{})
	checkAPI(t, err)
	lock := &observedElectionLock{ControllableResourceLockInterface: raw.(fake.ControllableResourceLockInterface), first: make(chan struct{})}
	lock.BlockLeaderElection()
	var worked atomic.Bool
	mgr, err := providerManager(cfg, ns, "in-memory", lock, 4*time.Second, 2*time.Second, func() {
		worked.Store(true)
		lock.BlockLeaderElection()
	})
	checkAPI(t, err)
	ctx, cancel := context.WithCancel(parent)
	stopped := make(chan struct{})
	var outcome error
	go func() { defer close(stopped); outcome = mgr.Start(ctx) }()
	defer func() { cancel(); <-stopped }()
	select {
	case <-lock.first:
	case <-stopped:
		t.Fatalf("manager stopped before a blocked election attempt: %v", outcome)
	case <-ctx.Done():
		t.Fatal("no blocked election attempt")
	}
	blocked := !worked.Load()
	select {
	case <-mgr.Elected():
		blocked = false
	default:
	}
	lock.UnblockLeaderElection()
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("blocked renewal did not cause loss of leadership")
	}
	// Read only once the leader elector has returned. Get returns a pointer
	// into the fake lock, so polling it while the elector writes would race.
	record, _, err := lock.Get(ctx)
	checkAPI(t, err)
	return fakeElectionReport{
		Blocked: blocked, Worked: worked.Load(),
		Lost:     ctx.Err() == nil && outcome != nil && strings.Contains(outcome.Error(), "leader election lost") && lock.denied.Load() >= 2,
		Retained: record != nil && record.HolderIdentity == lock.Identity() && record.LeaseDurationSeconds == 4,
	}
}

// Exercise a real controller, Kubernetes discovery and a watched object.
// No participant has permission to create or renew an API election object.
func TestKubernetesFakeElection(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 28*time.Second)
			defer cancel()
			c := createScopedOperator(t, cfg, "fake-lock-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"list", "watch", "get"}},
			})
			c.awaitConfigMapAccess(t, "watch", "")
			_, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{
				Name: "witness", Labels: map[string]string{"watched": "yes"},
			}}, metav1.CreateOptions{})
			checkAPI(t, err)
			root := "/api/v1/namespaces/" + c.ns + "/configmaps"
			witness := "GET " + root + "/witness"
			trace, front := proxyKubeconfigIntercept(t, c, true, func(_ *http.Request, op string) bool {
				switch op {
				case "GET /api", "GET /apis", "GET /api/v1", "GET " + root, "WATCH " + root, witness:
					return false
				}
				t.Errorf("unexpected API call %s", op)
				return true
			})
			var got fakeElectionReport
			if binary == "upstream" {
				got = upstreamFakeElection(t, ctx, front, c.ns)
			} else {
				cmd := c.configured(ctx, binary, "--fake-election-run")
				cmd.Stdin = strings.NewReader(c.ns)
				data, err := cmd.Output()
				checkAPI(t, err)
				checkAPI(t, json.Unmarshal(data, &got))
			}
			if !got.Blocked || !got.Worked || !got.Lost || !got.Retained {
				t.Fatalf("unexpected fake election outcome %+v", got)
			}
			if trace.count(witness) != 1 || trace.count("ok "+witness) != 1 || trace.count("WATCH "+root) == 0 {
				t.Fatal("expected a ConfigMap watch and exactly one successful worker GET")
			}
		})
	}
}
