//go:build envtest

package integration

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	coordination "k8s.io/api/coordination/v1"
	rbac "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// A pre-existing Lease holds the replica in standby while both watches
// deliver events. Election must reuse these feeds, including their queued
// changes, without any domain traffic from reconcilers before acquisition.
func TestKubernetesLeaderWarmup(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		t.Run(binary, func(t *testing.T) {
			exerciseLeaderWarmup(t, cfg, binary)
		})
	}
}

func exerciseLeaderWarmup(t *testing.T, cfg *rest.Config, binary string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 28*time.Second)
	defer cancel()
	const lock = "warm-worker"
	c := provisionOperator(t, cfg, "warm-"+binary,
		rbac.PolicyRule{APIGroups: []string{"coordination.k8s.io"}, Resources: []string{"leases"}, Verbs: []string{"create", "get", "patch", "update"}},
		rbac.PolicyRule{APIGroups: []string{"", "events.k8s.io"}, Resources: []string{"events"}, Verbs: []string{"create", "patch", "update"}},
	)
	get := metav1.GetOptions{}
	leases := c.admin.CoordinationV1().Leases(c.ns)
	configs := c.admin.CoreV1().ConfigMaps(c.ns)
	now := metav1.NewMicroTime(time.Now())
	peer, err := leases.Create(ctx, &coordination.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: lock},
		Spec: coordination.LeaseSpec{
			HolderIdentity: new("previous-holder"), LeaseDurationSeconds: new(int32(30)), LeaseTransitions: new(int32(7)),
			AcquireTime: &now, RenewTime: &now,
		},
	}, metav1.CreateOptions{})
	checkAPI(t, err)
	create := func(name, value string) *unstructured.Unstructured {
		t.Helper()
		root := upstreamGreeting()
		root.SetName(name)
		root.SetNamespace(c.ns)
		checkAPI(t, unstructured.SetNestedField(root.Object, value, "spec", "message"))
		root, err := c.greetings.Create(ctx, root, metav1.CreateOptions{})
		checkAPI(t, err)
		return root
	}
	old := create("replace", "obsolete")
	create("removed", "obsolete")
	first := create("first", "initial")
	roots := "/apis/lab.example/v1/namespaces/" + c.ns + "/greetings"
	children := "/api/v1/namespaces/" + c.ns + "/configmaps"
	lease := "/apis/coordination.k8s.io/v1/namespaces/" + c.ns + "/leases/" + lock
	var released atomic.Bool
	trace, front := proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
		if !released.Load() && (strings.Contains(op, roots) || strings.Contains(op, children)) &&
			op != "GET "+roots && op != "GET "+children && op != "WATCH "+roots && op != "WATCH "+children {
			t.Errorf("reconciler ran during standby: %s", op)
		}
		return false
	})
	metricsAddress, metricsClient := metricsListener(t)
	defer metricsClient.CloseIdleConnections()
	var upstream func(context.Context) error
	if binary == "upstream" {
		term, deadline, retry := 30*time.Second, 10*time.Second, time.Second
		upstream = func(ctx context.Context) error {
			return runUpstreamGreeting(ctx, front, manager.Options{
				Metrics:        metrics.Options{BindAddress: metricsAddress},
				LeaderElection: true, LeaderElectionID: lock, LeaderElectionNamespace: c.ns,
				LeaderElectionReleaseOnCancel: true, LeaseDuration: &term, RenewDeadline: &deadline, RetryPeriod: &retry,
				Controller: config.Controller{EnableWarmup: new(true)},
			}, c.ns)
		}
	}
	run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
		args := []string{"kubeconfig", c.ns, "--kubeconfig-server-options", "--http2", "--watch", "--conditions", "--workers=4",
			"--metrics-bind-address=" + metricsAddress, "--leader-elect", "--leader-election-warmup", "--leader-election-release-on-cancel", "--leader-election-id=" + lock,
			"--leader-election-identity=" + binary, "--leader-election-namespace=" + c.ns, "--lease-duration=30", "--renew-deadline=10", "--retry-period=1"}
		if binary != "greeting" {
			args = append([]string{"operator"}, args...)
		}
		return c.configured(ctx, binary, args...)
	}, upstream)
	defer run.stop(t)
	awaitOperator(t, run, "both watches in standby", func() (bool, string) {
		return trace.count("WATCH "+roots) > 0 && trace.count("WATCH "+children) > 0 && trace.count("ok GET "+lease) > 0,
			fmt.Sprintf("watch counts %d/%d, Lease reads %d", trace.count("WATCH "+roots), trace.count("WATCH "+children), trace.count("ok GET "+lease))
	})
	// Use the Lease ID alone as the label, even with a custom namespace
	// and identity. The upstream registry may also contain previous runs.
	checkLeaderMetric := func(value float64) {
		t.Helper()
		awaitOperator(t, run, fmt.Sprintf("leader status %g", value), func() (bool, string) {
			families, ok := readPrometheus(t, metricsClient, metricsAddress)
			if !ok {
				return false, "waiting for metrics"
			}
			if families["leader_election_slowpath_total"] != nil {
				t.Fatal("unexpected slowpath counter in the default registry")
			}
			family := families["leader_election_master_status"]
			if family == nil {
				return false, "missing leader_election_master_status"
			}
			if family.GetType().String() != "GAUGE" {
				t.Fatalf("leader metric type %s", family.GetType())
			}
			matches := 0
			for _, metric := range family.GetMetric() {
				labels := metric.GetLabel()
				if len(labels) != 1 || labels[0].GetName() != "name" {
					t.Fatalf("unexpected leader labels %v", labels)
				}
				if labels[0].GetValue() == lock {
					matches++
					if got := metric.GetGauge().GetValue(); got != value {
						return false, fmt.Sprintf("leader gauge %g, expected %g", got, value)
					}
				}
			}
			return matches == 1, fmt.Sprintf("expected one status for %s, got %d", lock, matches)
		})
	}
	checkLeaderMetric(0)
	feeds := make(map[string]int)
	for _, path := range []string{roots, children} {
		for _, method := range []string{"GET ", "WATCH "} {
			feeds[method+path] = trace.count(method + path)
		}
	}
	checkAPI(t, c.greetings.Delete(ctx, "removed", metav1.DeleteOptions{}))
	checkAPI(t, c.greetings.Delete(ctx, "replace", metav1.DeleteOptions{}))
	replacement := create("replace", "replacement")
	if replacement.GetUID() == old.GetUID() {
		t.Fatal("fixture did not replace root")
	}
	checkAPI(t, unstructured.SetNestedField(first.Object, "current", "spec", "message"))
	first, err = c.greetings.Update(ctx, first, metav1.UpdateOptions{})
	checkAPI(t, err)
	late := create("late", "arrived")
	reads := trace.count("ok GET " + lease)
	awaitOperator(t, run, "another standby election attempt", func() (bool, string) {
		return trace.count("ok GET "+lease) > reads, "missing Lease recheck"
	})
	pending, err := configs.List(ctx, metav1.ListOptions{})
	checkAPI(t, err)
	if len(pending.Items) != 0 {
		t.Fatal("standby wrote children")
	}
	for _, root := range []*unstructured.Unstructured{first, replacement, late} {
		unchanged, err := c.greetings.Get(ctx, root.GetName(), get)
		checkAPI(t, err)
		if unchanged.GetResourceVersion() != root.GetResourceVersion() {
			t.Fatal("standby modified a root")
		}
	}

	// Simulate orderly release by the peer. The next manager must use the
	// existing watch and acquire this exact record, before its term expires.
	released.Store(true)
	peer.Spec.HolderIdentity = new("")
	peer.Spec.LeaseDurationSeconds = new(int32(1))
	_, err = leases.Update(ctx, peer, metav1.UpdateOptions{})
	checkAPI(t, err)
	awaitOperator(t, run, "all current keys after takeover", func() (bool, string) {
		for _, root := range []*unstructured.Unstructured{first, replacement, late} {
			name := root.GetName()
			child, err := configs.Get(ctx, name, get)
			if apierrors.IsNotFound(err) {
				return false, "missing " + name
			}
			checkAPI(t, err)
			message, _, _ := unstructured.NestedString(root.Object, "spec", "message")
			if child.Data["message"] != message || !metav1.IsControlledBy(child, root) {
				t.Fatalf("reconciled stale %s: %v, owners %v", name, child.Data, child.OwnerReferences)
			}
			live, err := c.greetings.Get(ctx, name, get)
			checkAPI(t, err)
			generation, _, _ := unstructured.NestedInt64(live.Object, "status", "observedGeneration")
			ready, _, _ := unstructured.NestedBool(live.Object, "status", "ready")
			if !ready || generation != root.GetGeneration() {
				return false, "waiting for current status of " + name
			}
		}
		return true, ""
	})
	if _, err := configs.Get(ctx, "removed", get); !apierrors.IsNotFound(err) {
		t.Fatalf("removed root left a child: %v", err)
	}
	held, err := leases.Get(ctx, lock, get)
	checkAPI(t, err)
	if held.UID != peer.UID || held.Spec.HolderIdentity == nil || *held.Spec.HolderIdentity == "" || *held.Spec.HolderIdentity == "previous-holder" ||
		held.Spec.LeaseTransitions == nil || *held.Spec.LeaseTransitions != 8 {
		t.Fatalf("unexpected takeover: %+v", held.Spec)
	}
	checkLeaderMetric(1)
	for op, n := range feeds {
		if got := trace.count(op); got != n {
			t.Errorf("%s count changed from %d to %d during takeover", op, n, got)
		}
	}
	run.stop(t)
	if binary == "upstream" {
		awaitLeaderStoppedEvent(t, c, lock)
	}
	final, err := leases.Get(ctx, lock, get)
	checkAPI(t, err)
	if final.UID != peer.UID || final.Spec.HolderIdentity == nil || *final.Spec.HolderIdentity != "" {
		t.Fatalf("warm leader did not release its own Lease: %+v", final.Spec)
	}
}
