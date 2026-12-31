//go:build envtest

package integration

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

// Compare the exact histogram bounds, label sets, counts and values at
// stable points. The active gauges measure wall time and are checked as a
// pair rather than comparing absolute durations across different processes.
type queueScrape struct {
	Types         map[string]string
	Bounds        map[string][]float64
	Counts        map[string]uint64
	Depth         map[string]float64
	Adds, Retries float64
	Busy          bool
}

func readQueueScrape(t *testing.T, client *http.Client, address, name string) (queueScrape, bool) {
	t.Helper()
	s := queueScrape{Types: map[string]string{}, Bounds: map[string][]float64{}, Counts: map[string]uint64{}, Depth: map[string]float64{}}
	families, ok := readPrometheus(t, client, address)
	if !ok {
		return s, false
	}
	var unfinished, longest float64
	for _, suffix := range []string{"depth", "adds_total", "retries_total", "unfinished_work_seconds", "longest_running_processor_seconds", "queue_duration_seconds", "work_duration_seconds"} {
		family := families["workqueue_"+suffix]
		if family == nil {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["controller"] != name {
				continue
			}
			expected := map[string]string{"controller": name, "name": name}
			if suffix == "depth" {
				expected["priority"] = labels["priority"]
			}
			if !reflect.DeepEqual(labels, expected) || len(metric.GetLabel()) != len(expected) {
				t.Fatalf("unexpected workqueue_%s labels: %v", suffix, labels)
			}
			if s.Types[suffix] != "" && suffix != "depth" {
				t.Fatalf("duplicate queue metric %s", suffix)
			}
			s.Types[suffix] = family.GetType().String()
			switch suffix {
			case "depth":
				priority := labels["priority"]
				if _, dup := s.Depth[priority]; dup {
					t.Fatalf("duplicate workqueue priority %s", priority)
				}
				s.Depth[priority] = metric.GetGauge().GetValue()
			case "adds_total":
				s.Adds = metric.GetCounter().GetValue()
			case "retries_total":
				s.Retries = metric.GetCounter().GetValue()
			case "unfinished_work_seconds":
				unfinished = metric.GetGauge().GetValue()
			case "longest_running_processor_seconds":
				longest = metric.GetGauge().GetValue()
			default:
				h := metric.GetHistogram()
				s.Bounds[suffix] = histogramBounds(t, h)
				s.Counts[suffix] = h.GetSampleCount()
			}
		}
	}
	// A single worker means total elapsed work equals its oldest item.
	// The upstream sampler updates the two gauge series independently.
	if math.IsNaN(unfinished) || math.IsNaN(longest) || math.IsInf(unfinished, 0) || math.IsInf(longest, 0) || unfinished < 0 || longest < 0 {
		t.Fatal("invalid unfinished work duration")
	}
	if math.Abs(unfinished-longest) > .01 {
		return s, false
	}
	s.Busy = longest > 0
	return s, true
}

type queueMetricMode uint8

const (
	defaultQueueMetrics queueMetricMode = iota
	fifoQueueMetrics
	priorityQueueMetrics
	priorityClassMetrics
)

func TestKubernetesWorkqueueMetrics(t *testing.T) {
	compareQueueMetrics(t, defaultQueueMetrics)
}

func TestKubernetesConcurrentWorkqueueMetrics(t *testing.T) {
	t.Run("fifo", func(t *testing.T) { compareQueueMetrics(t, fifoQueueMetrics) })
	t.Run("priority", func(t *testing.T) { compareQueueMetrics(t, priorityQueueMetrics) })
	// Compare each priority with upstream directly, including zero gauges
	// after the backlog drains. These samples are never summed.
	t.Run("classes", func(t *testing.T) { compareQueueMetrics(t, priorityClassMetrics) })
}

func compareQueueMetrics(t *testing.T, mode queueMetricMode) {
	t.Helper()
	cfg, _ := startControlPlane(t)
	// Run the oracle even when -run selects only one executable.
	want := exerciseQueueMetrics(t, cfg, "upstream", mode)
	// Upstream's native priority provider distinguishes initial (-100)
	// from live (0) depth. Check both gauges in the oracle first, then
	// compare their sum with the public MetricsProvider's aggregate gauge.
	if mode == priorityQueueMetrics {
		for i, row := range want {
			want[i].Depth = map[string]float64{"": row.Depth["-100"] + row.Depth["0"]}
		}
	}
	for _, binary := range []string{"reference", controllerLab, "requests"} {
		t.Run(binary, func(t *testing.T) {
			got := exerciseQueueMetrics(t, cfg, binary, mode)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("workqueue metrics differ from upstream\n got %+v\nwant %+v", got, want)
			}
		})
	}
}

func exerciseQueueMetrics(t *testing.T, cfg *rest.Config, binary string, mode queueMetricMode) []queueScrape {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	c := provisionScopedOperator(t, cfg, "queue-"+binary, []rbac.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch"}},
	})
	path := "/api/v1/namespaces/" + c.ns + "/configmaps"
	var seen sync.Mutex
	var order []string
	var first, backlog string
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	trace, front := proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
		if !strings.HasPrefix(op, "GET "+path+"/") {
			return false
		}
		key := strings.TrimPrefix(op, "GET "+path+"/")
		seen.Lock()
		order = append(order, key)
		hold := len(order) == 1
		if hold {
			first, backlog = key, "early-b"
			if first == "early-b" {
				backlog = "early-a"
			}
		}
		seen.Unlock()
		if hold {
			select {
			case <-r.Context().Done():
				return true
			case <-release:
			}
		}
		return false
	})
	address, httpClient := metricsListener(t)
	defer httpClient.CloseIdleConnections()
	name := "requests"
	var upstream func(context.Context) error
	if binary == "upstream" {
		name = fmt.Sprintf("queue-%d", metricsRun.Add(1))
		upstream = func(ctx context.Context) error {
			return (observedRequests{workers: 1, fifo: mode == fifoQueueMetrics}).runUpstream(ctx, front, c.ns, address, name)
		}
	}
	configs := c.admin.CoreV1().ConfigMaps(c.ns)
	create := func(key string) {
		t.Helper()
		_, err := configs.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: key}}, metav1.CreateOptions{})
		checkAPI(t, err)
	}
	create("early-a")
	create("early-b")
	run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
		args := []string{"kubeconfig", "v1", "ConfigMap", c.ns, "--kubeconfig-server-options", "--http2", "--workers=1",
			"--watch", "--event-filter=generation", "--verify-after-ms=60000", "--metrics-bind-address=" + address}
		switch mode {
		case fifoQueueMetrics:
			args = append(args, "--concurrent-queue=requests", "--concurrent-queue-metrics")
		case priorityQueueMetrics:
			args = append(args, "--concurrent-priority-queue=requests", "--concurrent-queue-metrics")
		case priorityClassMetrics:
			args = append(args, "--concurrent-priority-queue=requests", "--concurrent-queue-metrics=priority")
		}
		if binary != "requests" {
			args = append([]string{"requests"}, args...)
		}
		return c.configured(ctx, binary, args...)
	}, upstream)
	defer run.stop(t)
	defer unblock()
	awaitOperator(t, run, "initial watch", func() (bool, string) {
		return trace.count("WATCH "+path) > 0, "watch is not open"
	})
	awaitOperator(t, run, "block the only worker", func() (bool, string) {
		seen.Lock()
		defer seen.Unlock()
		return len(order) > 0, "waiting for first GET"
	})
	create("next")
	create("last")
	var samples []queueScrape
	observe := func(phase string, adds, retries, initial, waiting float64, taken, finished uint64, busy bool) {
		t.Helper()
		var observed queueScrape
		awaitOperator(t, run, phase, func() (bool, string) {
			sample, ok := readQueueScrape(t, httpClient, address, name)
			if !ok {
				return false, "waiting for stable metrics"
			}
			observed = sample
			depth := map[string]float64{"-100": initial, "0": waiting}
			if mode == fifoQueueMetrics || mode == priorityQueueMetrics && binary != "upstream" {
				depth = map[string]float64{"": initial + waiting}
			}
			return len(sample.Types) == 7 && reflect.DeepEqual(sample.Depth, depth) &&
					sample.Adds == adds && sample.Retries == retries && sample.Busy == busy &&
					sample.Counts["queue_duration_seconds"] == taken && sample.Counts["work_duration_seconds"] == finished,
				fmt.Sprintf("queue snapshot %+v", sample)
		})
		if len(observed.Bounds) != 2 || len(observed.Bounds["work_duration_seconds"]) != 13 || !reflect.DeepEqual(observed.Bounds["work_duration_seconds"], observed.Bounds["queue_duration_seconds"]) {
			t.Fatalf("incomplete workqueue histograms: %v", observed.Bounds)
		}
		samples = append(samples, observed)
	}
	observe("new events and the initial backlog share a blocked worker", 4, 0, 1, 2, 1, 0, true)
	unblock()
	observe("four delayed verifications outside ready depth", 4, 4, 0, 0, 4, 4, false)
	checkAPI(t, configs.Delete(ctx, "next", metav1.DeleteOptions{}))
	observe("deletion preempts a delayed check", 5, 4, 0, 0, 5, 5, false)
	seen.Lock()
	got := append([]string(nil), order...)
	want := []string{first, "next", "last", backlog, "next"}
	if mode == fifoQueueMetrics {
		want = []string{first, backlog, "next", "last", "next"}
	}
	seen.Unlock()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("queue dispatch order %v, want %v", got, want)
	}
	trace.require(t, "ok GET "+path+"/early-a", "ok GET "+path+"/early-b", "ok GET "+path+"/next", "ok GET "+path+"/last", "missing GET "+path+"/next")
	return samples
}
