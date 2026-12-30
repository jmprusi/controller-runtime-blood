package conformance

import (
	"bytes"
	"math"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

type consistencyLabel struct{ operation, result string }
type consistencySample struct {
	count   uint64
	seconds float64
}

// controller-runtime v0.25.3 pkg/client/consistency.go measures completed
// waits, even when the subsequent cache lookup returns no object. The first
// observation of an operation and outcome creates its series.
func consistencySamples(t *testing.T, addr string) map[consistencyLabel]consistencySample {
	t.Helper()
	r := readRuntimeMetrics(addr)
	if r.err != nil {
		t.Fatal(r.err)
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(bytes.NewReader(r.body))
	if err != nil {
		t.Fatal(err)
	}
	const family = "controller_runtime_client_consistency_wait_duration_seconds"
	f := families[family]
	out := map[consistencyLabel]consistencySample{}
	if f == nil {
		return out
	}
	if f.GetHelp() == "" || f.GetType().String() != "HISTOGRAM" {
		t.Fatalf("missing HELP or histogram TYPE for %s", family)
	}
	bounds := [...]float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 4, 6, 8, 10, math.Inf(1)}
	for _, m := range f.Metric {
		labels := map[string]string{}
		for _, l := range m.Label {
			labels[l.GetName()] = l.GetValue()
		}
		k := consistencyLabel{labels["operation"], labels["result"]}
		if len(m.Label) != 2 || (k.operation != "get" && k.operation != "list") || (k.result != "success" && k.result != "timeout" && k.result != "error") {
			t.Fatalf("unexpected consistency wait labels %v", m.Label)
		}
		if _, ok := out[k]; ok {
			t.Fatalf("duplicate consistency series %+v", k)
		}
		h := m.GetHistogram()
		if h == nil || h.SampleSum == nil || h.SampleCount == nil || len(h.Bucket) != len(bounds) {
			t.Fatalf("incomplete consistency histogram for %v: %v", k, h)
		}
		s := consistencySample{h.GetSampleCount(), h.GetSampleSum()}
		if s.count == 0 || math.IsNaN(s.seconds) || math.IsInf(s.seconds, 0) || s.seconds < 0 {
			t.Fatalf("invalid consistency sample for %v: %+v", k, s)
		}
		var prev uint64
		for i, b := range h.Bucket {
			n := b.GetCumulativeCount()
			if b.GetUpperBound() != bounds[i] || b.CumulativeCount == nil || n < prev || n > s.count {
				t.Fatalf("invalid consistency bucket %d for %v: %v", i, k, b)
			}
			if s.count == 1 && ((s.seconds < bounds[i]-1e-6 && n == 0) || (s.seconds > bounds[i]+1e-6 && n != 0)) {
				t.Fatalf("inconsistent bucket %v for single observation %v", b, s)
			}
			prev = n
		}
		if prev != s.count {
			t.Fatalf("+Inf count %d for %v differs from sample count %d", prev, k, s.count)
		}
		out[k] = s
	}
	return out
}

func checkConsistencySamples(t *testing.T, addr string, want map[consistencyLabel]consistencySample) {
	t.Helper()
	got := consistencySamples(t, addr)
	if len(got) != len(want) {
		t.Fatalf("consistency observations %v, want %v", got, want)
	}
	for k, min := range want {
		sample := got[k]
		if sample.count != min.count || sample.seconds < min.seconds || sample.seconds > 5 {
			t.Fatalf("consistency observation %v = %+v, want %d observations totaling at least %.3fs", k, sample, min.count, min.seconds)
		}
	}
}

func TestConsistencyMetrics(t *testing.T) {
	binary := clientBinary(t)
	const (
		enabled   = " --read-your-writes"
		confirm   = " --confirm-child="
		discovery = "/apis/lab.example/v1"
	)
	root := greeting("kai", "5", "hello", greetingFinalizer)
	child := func(rv string) object { return greetingConfig(root, rv, "hello") }
	operator := func(t *testing.T, opts string) (*reconcileAPI, string) {
		t.Helper()
		var addr string
		q := startScripted(t, binary, func(s *httptest.Server) []string {
			s.Start()
			l := loopback(t)
			defer l.Close()
			addr = l.Addr().String()
			return append([]string{"operator", strings.TrimPrefix(s.URL, "http://127.0.0.1:"), "dev", "--watch", metricsFlag + addr}, strings.Fields(opts)...)
		})
		a := &reconcileAPI{queueAPI: q}
		a.discover(discovery, greetingDiscovery, greetings)
		return a, addr
	}
	start := func(t *testing.T, opts string, children ...object) (childConfirmation, string) {
		t.Helper()
		a, addr := operator(t, opts)
		a.discover("/api/v1", coreDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("4"))
		a.expect("GET", configsPath, nil).ok(snapshot("8", children...).response)
		w := a.scopedWatches(map[string]watchScope{"4": {greetings, false}, "8": {configsPath, false}})
		return childConfirmation{a, w["4"], w["8"]}, addr
	}

	for _, mode := range []string{"get", "list"} {
		success := consistencyLabel{mode, "success"}
		t.Run(mode+"-held", func(t *testing.T) {
			t.Parallel()
			c, addr := start(t, enabled+confirm+mode, child("8"))
			pending := c.repair(root)
			checkConsistencySamples(t, addr, nil)
			pending.ok(child("10"))
			c.quiet(180 * time.Millisecond)
			checkConsistencySamples(t, addr, nil)
			c.children.sendEvent("ADDED", indexedConfig("progress", "11"))
			ready := c.ready("kai")
			checkConsistencySamples(t, addr, map[consistencyLabel]consistencySample{success: {1, 0.12}})
			c.stop(ready)
		})
		t.Run(mode+"-missing", func(t *testing.T) {
			t.Parallel()
			c, addr := start(t, enabled+confirm+mode)
			// Only the live GET sees the matching child. Successful cache
			// consistency plus an empty result triggers a delayed retry.
			c.begin(root, false).ok(child("9"))
			retry := c.get("kai")
			checkConsistencySamples(t, addr, map[consistencyLabel]consistencySample{success: {1, 0}})
			retry.ok(root)
			c.expect("GET", configsPath+"/kai", nil).ok(child("9"))
			again := c.get("kai")
			checkConsistencySamples(t, addr, map[consistencyLabel]consistencySample{success: {2, 0}})
			c.stop(again)
		})
		t.Run(mode+"-deadline-and-recovery", func(t *testing.T) {
			t.Parallel()
			c, addr := start(t, enabled+confirm+mode+" --reconcile-timeout-ms=400 --retry-base-ms=30", child("8"))
			c.repair(root).ok(child("10"))
			retry := c.get("kai")
			expected := map[consistencyLabel]consistencySample{{mode, "timeout"}: {1, 0.25}}
			checkConsistencySamples(t, addr, expected)
			// An unrelated object advances the feed without enqueuing a child
			// notification. The next attempt contributes to a separate series.
			c.children.sendEvent("ADDED", indexedConfig("progress", "11"))
			retry.ok(root)
			c.expect("GET", configsPath+"/kai", nil).ok(child("10"))
			ready := c.ready("kai")
			expected[success] = consistencySample{1, 0}
			checkConsistencySamples(t, addr, expected)
			c.stop(ready)
		})
		t.Run(mode+"-dynamic-retired", func(t *testing.T) {
			t.Parallel()
			a, addr := operator(t, enabled+confirm+"dynamic-"+mode)
			a.expect("GET", greetings, nil).ok(greetingList("4"))
			w := a.scopedWatches(map[string]watchScope{"4": {greetings, false}})["4"]
			w.sendEvent("ADDED", root)
			a.discover("/api/v1", coreDiscovery, greetings)
			a.expect("GET", configsPath, nil).ok(snapshot("8").response)
			feed := dynamicSyncedAt(a, greetings+"/kai", configsPath, "8", root)
			c := childConfirmation{a, w, feed}
			a.discover("/api/v1", coreDiscovery, greetings)
			a.expect("GET", configsPath+"/kai", nil).reject(404)
			create := operatorMutation(a, "POST", configsPath, greetingConfig(root, "", "hello"))
			create.reply(exchange{status: 201, response: child("10")})
			c.quiet(180 * time.Millisecond)
			checkConsistencySamples(t, addr, nil)
			w.sendEvent("DELETED", greeting("kai", "6", "hello", greetingFinalizer))
			disconnected(t, feed)
			// The cache producer and waiting reader finish independently.
			until := time.Now().Add(time.Second)
			for len(consistencySamples(t, addr)) == 0 && time.Now().Before(until) {
				time.Sleep(10 * time.Millisecond)
			}
			checkConsistencySamples(t, addr, map[consistencyLabel]consistencySample{{mode, "error"}: {1, 0.12}})
			stopManager(a, syscall.SIGTERM, w)
		})
	}
	for name, flags := range map[string]string{"disabled": confirm + "get", "live-only": enabled} {
		t.Run(name, func(t *testing.T) {
			c, addr := start(t, flags, child("8"))
			c.repair(root).ok(child("10"))
			ready := c.ready("kai")
			checkConsistencySamples(t, addr, nil)
			c.stop(ready)
		})
	}
	t.Run("manager-count", func(t *testing.T) {
		a, _, addr := observedManager(t, binary, devController+sharedFlags+enabled+" --cache-count=dev-sync,apps/v1,Deployment,spec.source.keys,spec.binding.keys", false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.page("").ok(personList("1"))
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "2", indexedDeployment("first", "2", "x")))
		streams := a.ownedRequests(map[string]string{people: "1", deploymentPath: "2"})
		p := indexedPerson("kai", "3", "x")
		streams[people].sendEvent("ADDED", p)
		a.get("kai").ok(p)
		patch := a.patch("kai", "3", object{key: "1"})
		checkConsistencySamples(t, addr, map[consistencyLabel]consistencySample{{"list", "success"}: {1, 0}})
		stopManager(a, syscall.SIGTERM, streams[people], streams[deploymentPath], patch)
	})
}
