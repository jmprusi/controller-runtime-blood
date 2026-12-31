//go:build envtest

package integration

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// Block a real ConfigMap read in each shutdown group. A separate pair of
// admitted reviews keeps the webhook server and the election alive after
// the cache streams disappear. This orders the observations without
// comparing timestamps or relying on TCP disconnect scheduling.
func TestKubernetesShutdownOrder(t *testing.T) {
	compareKubernetesShutdown(t, "--graceful-shutdown-timeout-ms=9000", 9*time.Second, shutdownOrdered)
}

type shutdownRead struct {
	path   string
	count  atomic.Int32
	allow  chan struct{}
	finish func()
}

type shutdownReads struct {
	all, leader *shutdownRead
}

func makeShutdownReads(t *testing.T, c *testCluster) *shutdownReads {
	t.Helper()
	makeRead := func(name string) *shutdownRead {
		_, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(t.Context(), &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
		checkAPI(t, err)
		allow := make(chan struct{})
		return &shutdownRead{path: "GET /api/v1/namespaces/" + c.ns + "/configmaps/" + name, allow: allow, finish: sync.OnceFunc(func() { close(allow) })}
	}
	return &shutdownReads{all: makeRead("replicas-stop"), leader: makeRead("leader-stop")}
}

func (s *shutdownReads) intercept(t *testing.T, r *http.Request, op string) {
	if s == nil {
		return
	}
	for _, read := range []*shutdownRead{s.all, s.leader} {
		if op != read.path {
			continue
		}
		if read.count.Add(1) != 1 {
			t.Errorf("repeated shutdown read %s", op)
		}
		if read == s.leader {
			select {
			case <-s.all.allow:
			default:
				t.Error("leader shutdown overtook the all-replica group")
			}
		}
		select {
		case <-read.allow:
		case <-r.Context().Done():
			t.Errorf("shutdown read canceled before release: %s", op)
		}
	}
}

func (s *shutdownReads) register(t *testing.T, mgr manager.Manager, ns string) {
	if s == nil {
		return
	}
	// Register in reverse order. Stop order is determined by the group.
	for _, name := range []string{"leader-stop", "replicas-stop"} {
		checkAPI(t, mgr.Add(liveManagerTask{leader: name == "leader-stop", run: func(ctx context.Context) error {
			<-ctx.Done()
			grace, cancel := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
			defer cancel()
			return mgr.GetAPIReader().Get(grace, client.ObjectKey{Namespace: ns, Name: name}, &core.ConfigMap{})
		}}))
	}
}

func (s *shutdownReads) check(t *testing.T, run *operatorRun, trace *apiTrace, watches *atomic.Int32, checkStage func(float64)) {
	if s == nil {
		return
	}
	for _, read := range []*shutdownRead{s.all, s.leader} {
		awaitOperator(t, run, "shutdown callback "+read.path, func() (bool, string) {
			return read.count.Load() == 1, fmt.Sprintf("all=%d leader=%d", s.all.count.Load(), s.leader.count.Load())
		})
		if watches.Load() != 2 {
			t.Fatalf("shared caches closed during %s (%d watches left)", read.path, watches.Load())
		}
		if read == s.leader && trace.count("ok "+s.all.path) != 1 {
			t.Fatal("leader callback preceded the all-replica response")
		}
		checkStage(2)
		read.finish()
	}
}

func (s *shutdownReads) release() {
	if s != nil {
		s.all.finish()
		s.leader.finish()
	}
}

func (s *shutdownReads) verify(t *testing.T, trace *apiTrace) {
	if s == nil {
		return
	}
	for _, read := range []*shutdownRead{s.all, s.leader} {
		if read.count.Load() != 1 || trace.count("ok "+read.path) != 1 {
			t.Errorf("expected exactly one successful callback for %s", read.path)
		}
	}
}
