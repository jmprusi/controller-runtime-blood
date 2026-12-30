//go:build envtest

package integration

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

// Stall exactly one named GET on a negotiated HTTP/2 stream. A new key must
// enter through the watch and finish while the first key is still in flight.
// The stream must close at the callback's deadline and only the stalled key
// gets a second attempt. A later event must use the original watch.
func TestKubernetesReconcileTimeout(t *testing.T) {
	cfg, _ := startControlPlane(t)
	// Run the oracle even when -run selects only one executable.
	want := runAttemptDeadline(t, cfg, "upstream")
	for _, binary := range []string{"reference", controllerLab, "requests"} {
		t.Run(binary, func(t *testing.T) {
			got := runAttemptDeadline(t, cfg, binary)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("controller metrics differ from upstream\n got %+v\nwant %+v", got, want)
			}
		})
	}
}

func runAttemptDeadline(t *testing.T, cfg *rest.Config, binary string) reconcileScrape {
	t.Helper()
	const deadline = 1250 * time.Millisecond
	c := provisionScopedOperator(t, cfg, "timeout-"+binary, []rbac.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch"}},
	})
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	path := "/api/v1/namespaces/" + c.ns + "/configmaps"
	stalled := "GET " + path + "/slow"
	var held atomic.Bool
	closed := make(chan time.Duration, 1)
	trace, front := proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
		if op != stalled || !held.CompareAndSwap(false, true) {
			return false
		}
		start := time.Now()
		select {
		case <-r.Context().Done():
			closed <- time.Since(start)
		case <-ctx.Done():
		}
		return true
	})
	create := func(key string) {
		t.Helper()
		_, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: key}}, metav1.CreateOptions{})
		checkAPI(t, err)
	}
	create("slow")
	address, httpClient := metricsListener(t)
	name := "requests"
	var upstream func(context.Context) error
	if binary == "upstream" {
		name = fmt.Sprintf("deadline-%d", metricsRun.Add(1))
		upstream = func(ctx context.Context) error {
			return (observedRequests{workers: 3, timeout: deadline}).runUpstream(ctx, front, c.ns, address, name)
		}
	}
	run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
		args := []string{"kubeconfig", "v1", "ConfigMap", c.ns, "--watch", "--workers=3", "--event-filter=generation",
			"--http2", "--kubeconfig-server-options", "--metrics-bind-address=" + address, "--retry-base-ms=100", "--retry-max-ms=1000",
			fmt.Sprintf("--reconcile-timeout-ms=%d", deadline.Milliseconds())}
		if binary != "requests" {
			args = append([]string{"requests"}, args...)
		}
		return c.configured(ctx, binary, args...)
	}, upstream)
	defer run.stop(t)
	awaitOperator(t, run, "hold one GET", func() (bool, string) {
		return held.Load() && trace.count("WATCH "+path) > 0, "missing held GET or watch"
	})
	watches := trace.count("WATCH " + path)
	create("fast")
	var last reconcileScrape
	awaitCounters := func(phase string, success, errors, active float64) {
		t.Helper()
		awaitOperator(t, run, phase, func() (bool, string) {
			s, ok := readControllerScrape(t, httpClient, address, name)
			if !ok {
				return false, "metrics unavailable"
			}
			last = s
			return s.Values["active_workers"] == active && s.Values["reconcile_total/success"] == success &&
				s.Values["reconcile_total/error"] == errors && s.Values["reconcile_errors_total"] == errors &&
				s.Values["reconcile_timeouts_total"] == errors && s.Values["terminal_reconcile_errors_total"] == 0 &&
				s.Observations == uint64(success+errors), fmt.Sprintf("counters %v, samples %d", s.Values, s.Observations)
		})
	}
	awaitCounters("sibling while another worker is blocked", 1, 0, 1)
	select {
	case elapsed := <-closed:
		// The deadline begins before the proxy sees a cold TLS connection.
		if elapsed < deadline/2 || elapsed > deadline+time.Second {
			t.Fatalf("held GET cancelled after %s with %s timeout", elapsed, deadline)
		}
	case <-time.After(deadline + time.Second):
		t.Fatal("deadline left the HTTP/2 stream open")
	}
	awaitCounters("retry the timed-out key", 2, 1, 0)
	create("later")
	awaitCounters("deliver through the existing watch", 3, 1, 0)
	for op, n := range map[string]int{stalled: 2, "GET " + path + "/fast": 1, "GET " + path + "/later": 1, "WATCH " + path: watches} {
		if got := trace.count(op); got != n {
			t.Errorf("%s count %d want %d", op, got, n)
		}
	}
	trace.require(t, "ok "+stalled, "ok GET "+path+"/fast", "ok GET "+path+"/later")
	return last
}
