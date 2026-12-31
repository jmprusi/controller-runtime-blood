//go:build envtest

package integration

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os/exec"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// controller-runtime uses a process-wide registry. Select an unused label
// for each run, so go test -count=N cannot carry counters between fixtures.
var metricsRun atomic.Uint64

type observedRequests struct {
	fifo    bool
	workers int
	poll    bool
	timeout time.Duration
}

func (policy observedRequests) runUpstream(ctx context.Context, cfg *rest.Config, ns, address, name string) error {
	return policy.runWithMetrics(ctx, cfg, ns, name, metrics.Options{BindAddress: address})
}

func (policy observedRequests) runWithMetrics(ctx context.Context, cfg *rest.Config, ns, name string, opts metrics.Options) error {
	m, err := manager.New(cfg, manager.Options{
		HealthProbeBindAddress: "0", Metrics: opts,
		Cache: cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
	})
	if err != nil {
		return err
	}
	options := controller.Options{MaxConcurrentReconciles: policy.workers, ReconciliationTimeout: policy.timeout}
	if policy.fifo {
		priority := false
		options.UsePriorityQueue = &priority
	}
	if policy.timeout > 0 {
		options.RateLimiter = workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](100*time.Millisecond, time.Second)
	}
	if policy.poll {
		options.RateLimiter = workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](time.Second, 2*time.Second)
	}
	err = builder.ControllerManagedBy(m).Named(name).
		For(&core.ConfigMap{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		WithOptions(options).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			var obj core.ConfigMap
			if err := m.GetAPIReader().Get(ctx, req.NamespacedName, &obj); err != nil {
				return reconcile.Result{}, client.IgnoreNotFound(err)
			}
			if policy.timeout > 0 {
				return reconcile.Result{}, nil
			}
			if policy.poll {
				return reconcile.Result{Requeue: obj.Labels["lab.example/ready"] != "yes"}, nil
			}
			return reconcile.Result{RequeueAfter: time.Minute}, nil
		}))
	if err != nil {
		return err
	}
	return m.Start(ctx)
}

// Compare the wire schema and deterministic counter values to an upstream
// scrape. Actual elapsed times depend on the host. Compare histogram bounds
// and observation counts and require a positive measured duration instead.
type reconcileScrape struct {
	Types        map[string]string
	Values       map[string]float64
	Bounds       []float64
	Observations uint64
}

func readPrometheus(t *testing.T, client *http.Client, address string) (map[string]*dto.MetricFamily, bool) {
	t.Helper()
	resp, err := client.Get("http://" + address + "/metrics")
	if err != nil {
		return nil, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics HTTP %d", resp.StatusCode)
	}
	// Consume the entire response under the HTTP deadline. Parsing the
	// process-wide registry can be expensive in a long race-instrumented
	// suite and must not consume the time left for network reads.
	body, err := io.ReadAll(resp.Body)
	checkAPI(t, err)
	parser := expfmt.NewTextParser(model.LegacyValidation)
	all, err := parser.TextToMetricFamilies(bytes.NewReader(body))
	checkAPI(t, err)
	return all, true
}

func histogramBounds(t *testing.T, h *dto.Histogram) []float64 {
	t.Helper()
	count := h.GetSampleCount()
	if count > 0 && !(h.GetSampleSum() > 0) {
		t.Fatal("missing duration")
	}
	var n uint64
	var bounds []float64
	for _, b := range h.GetBucket() {
		if b.GetCumulativeCount() < n || b.GetCumulativeCount() > count {
			t.Fatal("inconsistent histogram")
		}
		n = b.GetCumulativeCount()
		bounds = append(bounds, b.GetUpperBound())
	}
	if len(bounds) == 0 || !math.IsInf(bounds[len(bounds)-1], 1) || n != count {
		t.Fatal("missing +Inf bucket")
	}
	return bounds
}

func readControllerScrape(t *testing.T, client *http.Client, address, name string) (reconcileScrape, bool) {
	t.Helper()
	all, ok := readPrometheus(t, client, address)
	if !ok {
		return reconcileScrape{}, false
	}
	return controllerSample(t, all, name), true
}

// Process values vary across scrapes and runtimes. Verify the units,
// series types and monotonic counter independently of controller labels.
func checkProcessScrape(t *testing.T, all map[string]*dto.MetricFamily, previous float64) float64 {
	t.Helper()
	sample := func(name string, kind dto.MetricType, help string) *dto.Metric {
		t.Helper()
		f := all[name]
		if f == nil || f.GetType() != kind || f.GetHelp() != help || len(f.GetMetric()) != 1 || len(f.Metric[0].Label) != 0 {
			t.Fatalf("expected one unlabelled %s sample of type %v with upstream units", name, kind)
		}
		return f.Metric[0]
	}
	cpu := sample("process_cpu_seconds_total", dto.MetricType_COUNTER, "Total user and system CPU time spent in seconds.").GetCounter().GetValue()
	rss := sample("process_resident_memory_bytes", dto.MetricType_GAUGE, "Resident memory size in bytes.").GetGauge().GetValue()
	if math.IsNaN(cpu) || math.IsInf(cpu, 0) || cpu < previous {
		t.Fatalf("invalid CPU time %g after %g seconds", cpu, previous)
	}
	if !(rss > 0) || math.IsInf(rss, 0) || math.Trunc(rss) != rss {
		t.Fatalf("invalid resident size %g bytes", rss)
	}
	return cpu
}

func controllerSample(t *testing.T, all map[string]*dto.MetricFamily, name string) reconcileScrape {
	t.Helper()
	s := reconcileScrape{Types: map[string]string{}, Values: map[string]float64{}}
	for _, suffix := range []string{"active_workers", "max_concurrent_reconciles", "reconcile_total", "reconcile_errors_total", "reconcile_timeouts_total", "terminal_reconcile_errors_total", "reconcile_time_seconds"} {
		f := all["controller_runtime_"+suffix]
		if f == nil {
			continue
		}
		for _, metric := range f.GetMetric() {
			var controllerName, result string
			for _, l := range metric.GetLabel() {
				switch l.GetName() {
				case "controller":
					controllerName = l.GetValue()
				case "result":
					result = l.GetValue()
				default:
					t.Fatalf("unexpected %s label on %s", l.GetName(), suffix)
				}
			}
			if controllerName != name {
				continue
			}
			s.Types[suffix] = f.GetType().String()
			key := suffix
			if result != "" {
				key += "/" + result
			}
			if _, dup := s.Values[key]; dup {
				t.Fatalf("duplicate metric %s", key)
			}
			switch s.Types[suffix] {
			case "COUNTER":
				s.Values[key] = metric.GetCounter().GetValue()
			case "GAUGE":
				s.Values[key] = metric.GetGauge().GetValue()
			case "HISTOGRAM":
				h := metric.GetHistogram()
				s.Observations = h.GetSampleCount()
				s.Bounds = histogramBounds(t, h)
			default:
				t.Fatalf("unexpected metric type %s", s.Types[suffix])
			}
		}
	}
	return s
}

func metricsListener(t *testing.T) (string, *http.Client) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	checkAPI(t, err)
	address := listener.Addr().String()
	checkAPI(t, listener.Close())
	return address, &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

func runControllerMetrics(t *testing.T, cfg *rest.Config, binary string, poll bool) []reconcileScrape {
	t.Helper()
	c := provisionScopedOperator(t, cfg, "metrics-"+binary, []rbac.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"list", "watch", "get"}},
	})
	address, httpClient := metricsListener(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cms := c.admin.CoreV1().ConfigMaps(c.ns)
	obj, err := cms.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "observed"}}, metav1.CreateOptions{})
	checkAPI(t, err)
	name := "requests"
	var upstream func(context.Context) error
	if binary == "upstream" {
		name = fmt.Sprintf("requests-%d", metricsRun.Add(1))
		upstream = func(ctx context.Context) error {
			return (observedRequests{workers: 3, poll: poll}).runUpstream(ctx, c.cfg, c.ns, address, name)
		}
	}
	run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
		args := []string{"in-cluster", "v1", "ConfigMap", c.ns, "--watch", "--workers=3", "--event-filter=generation", "--http2", "--metrics-bind-address=" + address}
		if poll {
			args = append(args, "--requeue-until-label=lab.example/ready=yes", "--retry-base-ms=1000", "--retry-max-ms=2000")
		} else {
			args = append(args, "--verify-after-ms=60000")
		}
		if binary != "requests" {
			args = append([]string{"requests"}, args...)
		}
		return c.command(ctx, binary, args...)
	}, upstream)
	defer run.stop(t)
	var samples []reconcileScrape
	var cpu float64
	result := "requeue_after"
	if poll {
		result = "requeue"
	}
	observe := func(phase string) {
		t.Helper()
		var snapshot reconcileScrape
		awaitOperator(t, run, phase, func() (bool, string) {
			all, ok := readPrometheus(t, httpClient, address)
			if !ok {
				return false, "listener not ready"
			}
			cpu = checkProcessScrape(t, all, cpu)
			s := controllerSample(t, all, name)
			snapshot = s
			return s.Observations == uint64(len(samples)+1) && s.Values["active_workers"] == 0 &&
				s.Values["reconcile_total/success"] == float64(len(samples)) && s.Values["reconcile_total/"+result] == 1, fmt.Sprintf("scrape %+v", s)
		})
		if len(snapshot.Types) != 7 || len(snapshot.Values) != 9 || len(snapshot.Bounds) != 41 || snapshot.Values["max_concurrent_reconciles"] != 3 {
			t.Fatalf("incomplete metrics from %s: %+v", binary, snapshot)
		}
		samples = append(samples, snapshot)
	}
	observe("first result " + result)
	if poll {
		// GenerationChangedPredicate suppresses this label-only change.
		// The rate-limited requeue must do a fresh GET to notice it.
		obj.Labels = map[string]string{"lab.example/ready": "yes"}
		updated, err := cms.Update(ctx, obj, metav1.UpdateOptions{})
		checkAPI(t, err)
		if updated.Generation != obj.Generation {
			t.Fatal("label change must not wake the controller")
		}
		observe("poll for the label without a root notification")
	}
	checkAPI(t, cms.Delete(ctx, obj.Name, metav1.DeleteOptions{}))
	observe("delete after " + result)
	return samples
}

func TestKubernetesControllerMetrics(t *testing.T) {
	compareControllerMetrics(t, false)
}

func TestKubernetesRequeue(t *testing.T) {
	compareControllerMetrics(t, true)
}

func compareControllerMetrics(t *testing.T, poll bool) {
	t.Helper()
	cfg, _ := startControlPlane(t)
	want := runControllerMetrics(t, cfg, "upstream", poll)
	for _, binary := range []string{"reference", controllerLab, "requests"} {
		t.Run(binary, func(t *testing.T) {
			if got := runControllerMetrics(t, cfg, binary, poll); !reflect.DeepEqual(got, want) {
				t.Errorf("controller metrics differ from upstream\n got %+v\nwant %+v", got, want)
			}
		})
	}
}
