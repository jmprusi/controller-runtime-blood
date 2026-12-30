//go:build envtest

package integration

import (
	"context"
	"fmt"
	"maps"
	"math"
	"net/http"
	"net/url"
	"os/exec"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/flowcontrol"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

const restCountFamily = "rest_client_requests_total"
const restRetryFamily = "rest_client_request_retries_total"

func restResponseCounts(t *testing.T, f *dto.MetricFamily, host string, shared bool) map[string]int {
	t.Helper()
	return restCounter(t, f, host, shared, restCountFamily, "method", "Number of HTTP requests, partitioned by status code, method, and host.")
}

func restRetryCounts(t *testing.T, f *dto.MetricFamily, host string, shared bool) map[string]int {
	t.Helper()
	return restCounter(t, f, host, shared, restRetryFamily, "verb", "Number of request retries, partitioned by status code, verb, and host.")
}

func restCounter(t *testing.T, f *dto.MetricFamily, host string, shared bool, family, key, help string) map[string]int {
	t.Helper()
	counts := map[string]int{}
	if f == nil {
		return counts
	}
	if f.GetName() != family || f.GetType() != dto.MetricType_COUNTER || f.GetHelp() != help {
		t.Fatalf("unexpected REST family %s, type %s, help %q", f.GetName(), f.GetType(), f.GetHelp())
	}
	for _, m := range f.Metric {
		labels := map[string]string{}
		for _, pair := range m.Label {
			labels[pair.GetName()] = pair.GetValue()
		}
		if len(m.Label) != 3 || labels["code"] == "" || labels[key] == "" || labels["host"] == "" {
			t.Fatalf("unexpected REST metric labels")
		}
		if labels["host"] != host {
			// Upstream also registers the harness's clients and previous managers.
			if shared {
				continue
			}
			t.Fatal("unexpected authority in operator REST metrics")
		}
		v := m.Counter.GetValue()
		k := labels[key] + " " + labels["code"]
		if _, duplicate := counts[k]; duplicate || v <= 0 || math.Trunc(v) != v {
			t.Fatalf("invalid REST sample %q = %g", k, v)
		}
		counts[k] = int(v)
	}
	return counts
}

// Compare each manager against the actual requests crossing its own TLS
// gateway. Discovery, cache initialization and worker read counts can differ
// between implementations. The recording includes still-open watches.
func TestKubernetesRESTClientMetrics(t *testing.T) {
	exerciseRESTMetrics(t, false, false)
}

func exerciseRESTMetrics(t *testing.T, details, retries bool) {
	t.Helper()
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 28*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "rest-"+binary)
			address, hc := metricsListener(t)
			path := "/apis/lab.example/v1/namespaces/" + c.ns + "/greetings"
			children := "/api/v1/namespaces/" + c.ns + "/configmaps"
			const name = "observed"
			var mu sync.Mutex
			seen := map[string]int{}
			var changed atomic.Bool
			replay := newRESTReplay(children, name)
			payloads := restPayloads{target: map[restSeries]restDistribution{}, baseline: map[restSeries]restDistribution{}}
			trace, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
				if details {
					r.Header.Set("Accept-Encoding", "identity")
				}
				if op == "PATCH "+path+"/"+name && changed.CompareAndSwap(false, true) {
					// The first conditional finalizer write must lose to this real writer.
					_, err := c.greetings.Patch(ctx, name, types.MergePatchType, []byte(`{"metadata":{"annotations":{"outside":"preserve"}}}`), metav1.PatchOptions{})
					if err != nil {
						t.Errorf("concurrent update failed: %v", err)
					}
				}
				return false
			}, func(r *http.Response) {
				if retries {
					replay.observe(t, r)
				}
				if details {
					payloads.record(t, r)
				}
				mu.Lock()
				seen[r.Request.Method+" "+strconv.Itoa(r.StatusCode)]++
				mu.Unlock()
			})
			endpoint, err := url.Parse(front.Host)
			checkAPI(t, err)
			base := map[string]int{}
			retryBase := map[string]int{}
			var upstream func(context.Context) error
			if binary == "upstream" {
				if details {
					front.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(25, 1)
				}
				// Account for reuse of an ephemeral port across -count=N runs.
				families, err := crmetrics.Registry.Gather()
				checkAPI(t, err)
				for _, f := range families {
					if details {
						collectRESTDistributions(t, payloads.baseline, f, endpoint.Host, true)
					}
					if retries && f.GetName() == restRetryFamily {
						retryBase = restRetryCounts(t, f, endpoint.Host, true)
					}
					if f.GetName() == restCountFamily {
						base = restResponseCounts(t, f, endpoint.Host, true)
					}
				}
				upstream = func(ctx context.Context) error {
					return runUpstreamGreeting(ctx, front, manager.Options{Metrics: metrics.Options{BindAddress: address}}, c.ns)
				}
			}
			args := []string{"kubeconfig", c.ns, "--watch", "--http2", "--kubeconfig-server-options", "--metrics-bind-address=" + address}
			if details {
				names := "duration,request-size,response-size,rate-limiter"
				if retries {
					args = append(args, "--api-max-retries=3", "--api-watch-retries=3")
					names += ",retries"
				}
				args = append(args, "--api-qps=25", "--rest-metrics="+names)
			}
			if binary != "greeting" {
				args = append([]string{"operator"}, args...)
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.configured(ctx, binary, args...) }, upstream)
			defer run.stop(t)
			match := func(phase string, ready func(map[string]int) bool) {
				t.Helper()
				awaitOperator(t, run, phase, func() (bool, string) {
					families, ok := readPrometheus(t, hc, address)
					if !ok {
						return false, "waiting for first scrape"
					}
					got := restResponseCounts(t, families[restCountFamily], endpoint.Host, upstream != nil)
					for k, n := range base {
						got[k] -= n
						if got[k] == 0 {
							delete(got, k)
						}
					}
					mu.Lock()
					want := maps.Clone(seen)
					mu.Unlock()
					if !ready(want) || !maps.Equal(got, want) {
						return false, fmt.Sprintf("scrape %v, wire %v", got, want)
					}
					if retries {
						observed := restRetryCounts(t, families[restRetryFamily], endpoint.Host, upstream != nil)
						if ok, why := replay.matches(observed, retryBase); !ok {
							return false, why
						}
					}
					if details {
						return payloads.matches(t, families, endpoint.Host)
					}
					return true, ""
				})
			}
			match("open watch headers", func(counts map[string]int) bool {
				return trace.count("WATCH "+path) >= 1 && trace.count("WATCH "+children) >= 1 && counts["GET 200"] >= 2
			})
			item := upstreamGreeting()
			item.SetNamespace(c.ns)
			item.SetName(name)
			item.Object["spec"] = map[string]any{"message": "count real requests"}
			_, err = c.greetings.Create(ctx, item, metav1.CreateOptions{})
			checkAPI(t, err)
			awaitOperator(t, run, "recover optimistic conflict", func() (bool, string) {
				obj, err := c.greetings.Get(ctx, name, metav1.GetOptions{})
				checkAPI(t, err)
				ready, _, _ := unstructured.NestedBool(obj.Object, "status", "ready")
				return ready && obj.GetAnnotations()["outside"] == "preserve", "waiting for preserved annotation and Ready"
			})
			match("conflict, child, status", func(counts map[string]int) bool {
				return changed.Load() && counts["PATCH 409"] >= 1 && counts["PATCH 200"] >= 2 && counts["POST 201"] == 1 && counts["GET 404"] >= 1
			})
			checkAPI(t, c.greetings.Delete(ctx, name, metav1.DeleteOptions{}))
			awaitOperator(t, run, "child cleanup", func() (bool, string) {
				_, err := c.greetings.Get(ctx, name, metav1.GetOptions{})
				if apierrors.IsNotFound(err) {
					return true, ""
				}
				checkAPI(t, err)
				return false, "waiting for finalizer removal"
			})
			match("DELETE and finalizer", func(counts map[string]int) bool {
				return counts["DELETE 200"]+counts["DELETE 202"] == 1 && counts["PATCH 200"] >= 3 && counts["GET 404"] >= 2
			})
			if retries {
				replay.verify(t)
			}
		})
	}
}
