//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

// Compare the typed target worker to controller.NewTyped over a real
// ShardAssignment watch. Interrupt the target PATCH after its live GET.
// The sibling must still run, and retry must start with a fresh target GET.
func TestKubernetesTypedWorkerTimeout(t *testing.T) {
	cfg, _ := startControlPlane(t)
	cli := newLabKubectl(t, cfg)
	cli.run(t, "apply", "-f", "../../examples/stream/shardassignment.yaml")
	cli.run(t, "wait", "--for=condition=Established", "crd/shardassignments.lab.example", "--timeout=8s")
	want, wantQueue := exerciseTypedDeadline(t, cfg, "upstream")
	for _, binary := range []string{"reference", controllerLab, "stream"} {
		t.Run(binary, func(t *testing.T) {
			got, q := exerciseTypedDeadline(t, cfg, binary)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("target metrics differ from upstream\n got %+v\nwant %+v", got, want)
			}
			if !reflect.DeepEqual(q, wantQueue) {
				t.Errorf("typed queue differs from upstream\n got %+v\nwant %+v", q, wantQueue)
			}
		})
	}
}

func exerciseTypedDeadline(t *testing.T, cfg *rest.Config, binary string) (reconcileScrape, queueScrape) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 28*time.Second)
	defer cancel()
	const deadline = 1300 * time.Millisecond
	names := []string{"slow", "fast", "later"}
	c := createScopedOperator(t, cfg, "typed-deadline-"+binary, []rbac.PolicyRule{
		{APIGroups: []string{"lab.example"}, Resources: []string{"shardassignments"}, Verbs: []string{"list", "watch"}},
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: names, Verbs: []string{"get", "patch"}},
	})
	c.awaitConfigMapAccess(t, "get", names[0])
	dyn, err := dynamic.NewForConfig(cfg)
	checkAPI(t, err)
	assignments := dyn.Resource(assignmentGVK.GroupVersion().WithResource("shardassignments")).Namespace(c.ns)
	configs := c.admin.CoreV1().ConfigMaps(c.ns)
	for _, name := range names {
		_, err = configs.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
		checkAPI(t, err)
	}
	schedule := func(name string) {
		t.Helper()
		obj := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"target": name, "shard": int64(7)}}}
		obj.SetGroupVersionKind(assignmentGVK)
		obj.SetName(name)
		obj.SetNamespace(c.ns)
		_, err := assignments.Create(ctx, obj, metav1.CreateOptions{})
		checkAPI(t, err)
	}
	schedule("slow")
	collection := "/api/v1/namespaces/" + c.ns + "/configmaps"
	watch := "WATCH /apis/lab.example/v1/namespaces/" + c.ns + "/shardassignments"
	var held atomic.Bool
	closed := make(chan time.Duration, 1)
	trace, front := proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
		if op != "PATCH "+collection+"/slow" || !held.CompareAndSwap(false, true) {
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
	address, httpClient := metricsListener(t)
	var records bytes.Buffer
	name := "assignments/typed"
	var upstream func(context.Context) error
	if binary == "upstream" {
		name = fmt.Sprintf("typed-deadline-%d", metricsRun.Add(1))
		upstream = func(ctx context.Context) error {
			return runObservedAssignments(ctx, front, c.ns, name, address, deadline, &records)
		}
	}
	run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
		return c.configured(ctx, binary, "assignments", "kubeconfig", c.ns, "--watch", "--workers=2", "--http2", "--kubeconfig-server-options",
			"--log-reconciles", "--log-field=region=test", "--metrics-bind-address="+address, "--retry-base-ms=100", fmt.Sprintf("--reconcile-timeout-ms=%d", deadline.Milliseconds()))
	}, upstream)
	defer run.stop(t)
	awaitOperator(t, run, "typed worker PATCH", func() (bool, string) {
		return held.Load() && trace.count(watch) > 0, "no target PATCH or assignment watch"
	})
	watches := trace.count(watch)
	schedule("fast")
	awaitCounters := func(step string, success, retries, active float64) reconcileScrape {
		t.Helper()
		var result reconcileScrape
		awaitOperator(t, run, step, func() (bool, string) {
			s, ok := readControllerScrape(t, httpClient, address, name)
			if !ok {
				return false, "typed metrics unavailable"
			}
			result = s
			return s.Values["max_concurrent_reconciles"] == 2 && s.Values["active_workers"] == active &&
				s.Values["reconcile_total/success"] == success && s.Values["reconcile_total/error"] == retries &&
				s.Values["reconcile_timeouts_total"] == retries && s.Values["reconcile_errors_total"] == retries &&
				s.Observations == uint64(success+retries), fmt.Sprintf("typed counters %v observations %d", s.Values, s.Observations)
		})
		return result
	}
	awaitCounters("sibling while target PATCH is blocked", 1, 0, 1)
	select {
	case elapsed := <-closed:
		if elapsed < deadline/2 || elapsed > deadline+time.Second {
			t.Fatalf("target stream cancelled after %s with timeout %s", elapsed, deadline)
		}
	case <-time.After(deadline + time.Second):
		t.Fatal("typed worker deadline did not cancel its HTTP/2 stream")
	}
	awaitCounters("retry the target independently", 2, 1, 0)
	schedule("later")
	s := awaitCounters("continue on the same watch", 3, 1, 0)
	var queue queueScrape
	awaitOperator(t, run, "idle typed queue", func() (bool, string) {
		q, ok := readQueueScrape(t, httpClient, address, name)
		queue = q
		return ok && !q.Busy && q.Counts["work_duration_seconds"] == 4 && q.Counts["queue_duration_seconds"] == 4,
			fmt.Sprintf("typed queue counts %v adds %v retries %v busy %v", q.Counts, q.Adds, q.Retries, q.Busy)
	})
	if binary != "upstream" {
		projection, ok := readControllerScrape(t, httpClient, address, "assignments")
		if !ok || projection.Values["reconcile_total/success"] != 3 || projection.Observations != 3 || projection.Values["reconcile_timeouts_total"] != 0 {
			t.Errorf("projection counted target retry or timeout: %v", projection.Values)
		}
	}
	run.stop(t)
	data := run.out.Bytes()
	if upstream != nil {
		data = records.Bytes()
	}
	checkTypedAttemptLogs(t, data, name, upstream != nil)
	if got := trace.count(watch); got != watches {
		t.Errorf("assignment watch restarted %d -> %d", watches, got)
	}
	for _, target := range names {
		want := 1
		if target == "slow" {
			want++
		}
		path := collection + "/" + target
		for op, n := range map[string]int{"GET " + path: want, "PATCH " + path: want, "ok PATCH " + path: 1} {
			if got := trace.count(op); got != n {
				t.Errorf("%s count %d want %d", op, got, n)
			}
		}
		got, err := configs.Get(ctx, target, metav1.GetOptions{})
		checkAPI(t, err)
		if got.Data["shard-7"] != "ready" {
			t.Fatalf("missing typed target %s: %v", target, got.Data)
		}
	}
	return s, queue
}

// The interrupted PATCH and its retry have distinct contexts. Upstream
// attaches reconcileID to the callback logger, while the two local hosts
// also expose start and finish records linked to that same callback.
func checkTypedAttemptLogs(t *testing.T, data []byte, controllerName string, upstream bool) {
	t.Helper()
	ids := map[string]string{}
	timedOut := 0
	for line := range bytes.SplitSeq(bytes.TrimSpace(data), []byte{'\n'}) {
		var e struct {
			Controller, Namespace, Name, Msg, Message, Event, ReconcileID, ApplicationID, Region, Result string
			Fields                                                                                       map[string]string
			TimedOut                                                                                     bool
		}
		checkAPI(t, json.Unmarshal(line, &e))
		if upstream && e.Msg != "assignment-reconcile" || !upstream && e.Controller == "assignments" {
			continue
		}
		if e.Controller != controllerName || e.ReconcileID == "" || e.Name != "" || e.Namespace != "" {
			t.Fatal("missing typed worker identity or unexpected serialization of the opaque key")
		}
		id := e.ReconcileID
		if upstream {
			if e.Region != "test" || e.ApplicationID != id || ids[id] != "" {
				t.Fatal("missing fields, mismatched context or reused typed reconcile ID")
			}
			ids[id] = "finish"
			continue
		}
		if e.Fields["region"] != "test" {
			t.Fatal("missing typed log fields")
		}
		switch e.Event {
		case "start":
			if ids[id] != "" {
				t.Fatal("duplicate typed start")
			}
		case "application":
			if ids[id] != "start" || e.Message != "assignment-reconcile" {
				t.Fatal("unmatched typed callback")
			}
		case "finish":
			if ids[id] != "application" {
				t.Fatal("unmatched typed completion")
			}
			if e.TimedOut {
				timedOut++
			}
			if (e.TimedOut && e.Result != "error") || (!e.TimedOut && e.Result != "success") {
				t.Fatal("wrong outcome for typed attempt")
			}
		default:
			t.Fatal("unexpected typed log event")
		}
		ids[id] = e.Event
	}
	if len(ids) != 4 || (!upstream && timedOut != 1) {
		t.Fatalf("expected 4 typed attempts including a timed out call, got %d attempts, %d recorded timeouts", len(ids), timedOut)
	}
	for _, state := range ids {
		if state != "finish" {
			t.Fatal("incomplete typed reconcile logs")
		}
	}
}
