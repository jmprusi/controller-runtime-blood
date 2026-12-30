//go:build envtest

package integration

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Both replicas authenticate with the same scoped service account and a
// temporary kubeconfig. The Lease and the reporting instance on each Event
// give independent evidence of which process reconciled each generation.
func TestKubernetesLeaderHandoff(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, pair := range [][2]string{{"reference", "greeting"}, {"greeting", "reference"}} {
		t.Run(pair[0]+"-to-"+pair[1], func(t *testing.T) {
			c := provisionOperator(t, cfg, "handoff-"+pair[0],
				rbac.PolicyRule{APIGroups: []string{"coordination.k8s.io"}, Resources: []string{"leases"}, Verbs: []string{"create", "get", "patch"}},
				rbac.PolicyRule{APIGroups: []string{"events.k8s.io"}, Resources: []string{"events"}, Verbs: []string{"create"}},
			)
			c.handoff(t, pair)
		})
	}
}

func (c *testCluster) handoff(t *testing.T, pair [2]string) {
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	const name = "leader"
	const lock = "greeting-worker"
	root, err := c.greetings.Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "lab.example/v1", "kind": "Greeting",
		"metadata": map[string]any{"name": name, "namespace": c.ns},
		"spec":     map[string]any{"message": "first"},
	}}, metav1.CreateOptions{})
	checkAPI(t, err)
	spawn := func(binary string) (*operatorRun, string) {
		t.Helper()
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		checkAPI(t, err)
		addr := l.Addr().String()
		checkAPI(t, l.Close())
		args := []string{"kubeconfig", c.ns, "--watch", "--conditions", "--record-events", "--leader-elect",
			"--leader-election-id=" + lock, "--leader-election-namespace=" + c.ns, "--leader-election-identity=" + binary,
			"--lease-duration=3", "--renew-deadline=2", "--retry-period=1", "--workers=2",
			"--ready-check=lease,leader", "--ready-check=initial,reconciled,greetings", "--health-check=alive,ping",
			"--health-probe-bind-address=" + addr, "--metrics-bind-address=" + addr}
		if binary != "greeting" {
			args = append([]string{"operator"}, args...)
		}
		run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.configured(ctx, binary, args...) }, nil)
		return run, "http://" + addr
	}
	diagnostics := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 800 * time.Millisecond}
	defer diagnostics.CloseIdleConnections()
	get := func(url string) (int, string) {
		r, err := diagnostics.Get(url)
		if err != nil {
			return 0, err.Error()
		}
		defer r.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<17))
		if err != nil {
			return 0, err.Error()
		}
		return r.StatusCode, string(raw)
	}
	ready := func(p *operatorRun, base, binary, message string, transition int32) {
		t.Helper()
		awaitOperator(t, p, binary+" leadership and reconciliation", func() (bool, string) {
			code, body := get(base + "/readyz")
			if code != 200 {
				return false, body
			}
			code, body = get(base + "/readyz?verbose")
			if code != 200 || body != "[+]lease ok\n[+]initial ok\nok\n" {
				return false, body
			}
			code, metrics := get(base + "/metrics")
			if code != 200 || !strings.Contains(metrics, "mirror_manager_leader 1\n") || !strings.Contains(metrics, `mirror_events_total{controller="greetings",result="sent"} 1`) {
				return false, metrics
			}
			lease, err := c.admin.CoordinationV1().Leases(c.ns).Get(ctx, lock, metav1.GetOptions{})
			checkAPI(t, err)
			if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != binary || lease.Spec.LeaseTransitions == nil ||
				*lease.Spec.LeaseTransitions != transition || lease.Spec.RenewTime == nil || lease.Spec.AcquireTime == nil {
				return false, fmt.Sprintf("unexpected Lease: %+v", lease.Spec)
			}
			child, err := c.admin.CoreV1().ConfigMaps(c.ns).Get(ctx, name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				return false, "missing ConfigMap"
			}
			checkAPI(t, err)
			if !metav1.IsControlledBy(child, root) || child.Data["message"] != message {
				return false, "wrong owner or message"
			}
			current, err := c.greetings.Get(ctx, name, metav1.GetOptions{})
			checkAPI(t, err)
			generation, _, _ := unstructured.NestedInt64(current.Object, "status", "observedGeneration")
			if generation != root.GetGeneration() {
				return false, "status has not caught up"
			}
			events, err := c.admin.EventsV1().Events(c.ns).List(ctx, metav1.ListOptions{})
			checkAPI(t, err)
			counts := map[string]int{}
			for _, e := range events.Items {
				if e.Regarding.UID == root.GetUID() {
					if e.ReportingController != "mirror.blood.dev/greetings" || e.Reason != "Reconciled" || e.Action != "Reconcile" || e.Note != "ConfigMap is ready" || e.Type != "Normal" {
						t.Fatalf("unexpected operator Event: %+v", e)
					}
					counts[e.ReportingInstance]++
				}
			}
			return counts[binary] == 1 && len(counts) == int(transition)+1, fmt.Sprintf("event instances: %v", counts)
		})
	}
	active, first := spawn(pair[0])
	defer active.stop(t)
	ready(active, first, pair[0], "first", 0)
	standby, second := spawn(pair[1])
	defer standby.stop(t)
	awaitOperator(t, standby, "standby health", func() (bool, string) {
		healthy, _ := get(second + "/healthz")
		synced, _ := get(second + "/readyz")
		code, metrics := get(second + "/metrics")
		return healthy == 200 && synced == 503 && code == 200 && strings.Contains(metrics, "mirror_manager_leader 0\n") &&
			strings.Contains(metrics, `mirror_reconcile_total{controller="greetings",result="success"} 0`), metrics
	})
	awaitOperator(t, active, "renew while another replica waits", func() (bool, string) {
		lease, err := c.admin.CoordinationV1().Leases(c.ns).Get(ctx, lock, metav1.GetOptions{})
		checkAPI(t, err)
		s := lease.Spec
		return s.HolderIdentity != nil && *s.HolderIdentity == pair[0] && s.RenewTime != nil && s.AcquireTime != nil && s.RenewTime.Time.After(s.AcquireTime.Time), fmt.Sprintf("%+v", s)
	})
	active.stop(t)
	root, err = c.greetings.Get(ctx, name, metav1.GetOptions{})
	checkAPI(t, err)
	checkAPI(t, unstructured.SetNestedField(root.Object, "second", "spec", "message"))
	root, err = c.greetings.Update(ctx, root, metav1.UpdateOptions{})
	checkAPI(t, err)
	ready(standby, second, pair[1], "second", 1)
}
