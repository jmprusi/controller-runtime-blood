package conformance

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

type queueProgress struct{ adds, retries, taken, done int }

type queueSample struct {
	queueProgress
	depth                               map[string]int
	waited, worked, unfinished, longest float64
}

const overflowPriority = "exceeded_cardinality_limit"

// Classic metrics in controller-runtime v0.25.3 pkg/internal/metrics/workqueue.go.
// Sample counts are observed at Get and Done, including a skipped cached key.
func queueMetrics(t *testing.T, address string, want map[string]queueProgress) map[string]*queueSample {
	t.Helper()
	return queueMetricsFor(t, address, want, "")
}

// Only a named, instrumented concurrent driver exports a single depth
// series with priority="". The default dispatcher keeps numeric priorities.
func queueMetricsFor(t *testing.T, address string, want map[string]queueProgress, aggregate string) map[string]*queueSample {
	t.Helper()
	until := time.Now().Add(time.Second)
	if aggregate != "" {
		until = time.Now().Add(3 * time.Second)
	}
	for {
		r := readRuntimeMetrics(address)
		if r.err != nil {
			t.Fatal(r.err)
		}
		parser := expfmt.NewTextParser(model.LegacyValidation)
		families, err := parser.TextToMetricFamilies(bytes.NewReader(r.body))
		if err != nil {
			t.Fatal(err)
		}
		samples := map[string]*queueSample{}
		for controller := range want {
			samples[controller] = &queueSample{depth: map[string]int{}}
		}
		for name, kind := range map[string]string{
			"depth": "GAUGE", "adds_total": "COUNTER", "retries_total": "COUNTER",
			"queue_duration_seconds": "HISTOGRAM", "work_duration_seconds": "HISTOGRAM",
			"unfinished_work_seconds": "GAUGE", "longest_running_processor_seconds": "GAUGE",
		} {
			f := families["workqueue_"+name]
			// Depth has no samples until the first priority is observed.
			if name == "depth" && f == nil {
				continue
			}
			if f == nil || f.GetHelp() == "" || f.GetType().String() != kind {
				t.Fatalf("missing workqueue_%s, HELP or %s TYPE", name, kind)
			}
			seen := map[string]bool{}
			for _, m := range f.Metric {
				labels := map[string]string{}
				for _, l := range m.Label {
					labels[l.GetName()] = l.GetValue()
				}
				c := labels["controller"]
				s := samples[c]
				n := 2
				if name == "depth" {
					n++
				}
				if s == nil || labels["name"] != c || len(labels) != n || len(m.Label) != n || seen[c] && name != "depth" {
					t.Fatalf("unexpected or duplicate workqueue_%s labels %v", name, labels)
				}
				seen[c] = true
				switch kind {
				case "GAUGE", "COUNTER":
					v := m.GetGauge().GetValue()
					if kind == "COUNTER" {
						v = m.GetCounter().GetValue()
					}
					if v < 0 || math.IsNaN(v) || math.IsInf(v, 0) || (kind == "COUNTER" || name == "depth") && v != math.Trunc(v) {
						t.Fatalf("invalid workqueue_%s sample %v", name, v)
					}
					switch name {
					case "depth":
						p := labels["priority"]
						value, err := strconv.ParseInt(p, 10, 32)
						if c == aggregate {
							if _, present := labels["priority"]; !present || p != "" {
								t.Fatalf("concurrent depth has wrong priority label: %v", labels)
							}
						} else if p != overflowPriority && (err != nil || strconv.FormatInt(value, 10) != p) {
							t.Fatalf("invalid priority %q", p)
						}
						if _, ok := s.depth[p]; ok {
							t.Fatalf("duplicate priority %q", p)
						}
						s.depth[p] = int(v)
					case "adds_total":
						s.adds = int(v)
					case "retries_total":
						s.retries = int(v)
					case "unfinished_work_seconds":
						s.unfinished = v
					case "longest_running_processor_seconds":
						s.longest = v
					}
				case "HISTOGRAM":
					h := m.GetHistogram()
					if h == nil || h.SampleSum == nil || h.SampleCount == nil || len(h.Bucket) != 13 {
						t.Fatalf("incomplete %s histogram %v", name, h)
					}
					count, sum := h.GetSampleCount(), h.GetSampleSum()
					if math.IsNaN(sum) || math.IsInf(sum, 0) || sum < 0 || count == 0 && sum != 0 {
						t.Fatalf("bad histogram sum %v", h)
					}
					var prev uint64
					for i, b := range h.Bucket {
						bound := b.GetUpperBound()
						if i < 12 && !(math.Abs(bound/math.Pow10(i-8)-1) < 1e-12) || i == 12 && !math.IsInf(bound, 1) || b.CumulativeCount == nil || b.GetCumulativeCount() < prev {
							t.Fatalf("invalid bucket %d of workqueue_%s: %v", i, name, b)
						}
						prev = b.GetCumulativeCount()
					}
					if prev != count {
						t.Fatalf("inconsistent +Inf and count in %v", h)
					}
					if name == "queue_duration_seconds" {
						s.taken, s.waited = int(count), sum
					} else {
						s.done, s.worked = int(count), sum
					}
				}
			}
			if name != "depth" && len(seen) != len(samples) {
				t.Fatalf("missing registrations in workqueue_%s: %v", name, seen)
			}
		}
		ready := true
		for c, s := range samples {
			if s.queueProgress != want[c] {
				if time.Now().After(until) {
					t.Fatalf("%s queue %+v, want %+v", c, s, want[c])
				}
				ready = false
				continue
			}
			depth := 0
			for _, n := range s.depth {
				depth += n
			}
			if c == aggregate {
				if len(s.depth) != 1 {
					t.Fatalf("expected one aggregate depth series for %s: %v", c, s.depth)
				}
				// The driver samples active ages independently of Done. Wait
				// for a fresh idle sample; never accept stale gauges at rest.
				if s.taken == s.done && (s.unfinished != 0 || s.longest != 0) && time.Now().Before(until) {
					ready = false
					continue
				}
			}
			if s.adds > 0 && len(s.depth) == 0 || depth != s.adds-s.taken || s.taken == s.done && (s.unfinished != 0 || s.longest != 0) {
				t.Fatalf("inconsistent workqueue %s: %+v", c, s)
			}
		}
		if ready {
			return samples
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestWorkqueueMetrics(t *testing.T) {
	binary := clientBinary(t)
	const discovery = "/apis/lab.example/v1"
	const reader = "--controller=reader,lab.example/v1,Person,dev,requests"
	const priority = " --priority-annotation=urgency"
	item := func(name, rv string, p int) object {
		o := ownerRoot(name)
		m := o["metadata"].(object)
		m["resourceVersion"] = rv
		m["annotations"].(object)["urgency"] = strconv.Itoa(p)
		return o
	}
	t.Run("coalescing-priority-and-isolation", func(t *testing.T) {
		a, _, addr := observedManager(t, binary, reader+sharedFlags+" "+prodController+priority, true)
		check := func(w queueProgress) *queueSample {
			t.Helper()
			return queueMetrics(t, addr, map[string]queueProgress{"reader": w, "prod-sync": {}})["reader"]
		}
		first := a.expect("GET", discovery, nil)
		if s := check(queueProgress{}); len(s.depth) != 0 {
			t.Fatalf("priority before first add: %v", s.depth)
		}
		io.WriteString(first.ResponseWriter, groupDiscovery)
		close(first.done)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("dev"))
		prod := scopedPeople(a, "prod")
		prod.page("").ok(personList("prod"))
		streams := a.scopedWatches(map[string]watchScope{"dev": {people, false}, "prod": {prodPeople, true}})
		r := streams["dev"]
		r.sendEvent("ADDED", item("busy", "1", 0))
		held := a.get("busy")
		r.sendEvent("ADDED", item("queued", "2", -4))
		s := check(queueProgress{adds: 2, taken: 1})
		if s.depth["-4"] != 1 {
			t.Fatalf("expected low-priority pending key: %+v", s)
		}
		time.Sleep(220 * time.Millisecond)
		// Priority changes move one queued item and retain its wait start.
		// Updates to the busy key collapse into one future admission.
		r.sendEvent("MODIFIED", item("queued", "3", 9))
		r.sendEvent("MODIFIED", item("queued", "4", 1))
		r.sendEvent("MODIFIED", item("busy", "5", 2))
		r.sendEvent("MODIFIED", item("busy", "6", 2))
		close(r.done)
		r = a.scopedWatches(map[string]watchScope{"6": {people, false}})["6"]
		s = check(queueProgress{adds: 2, taken: 1})
		if old, ok := s.depth["-4"]; !ok || old != 0 || s.depth["9"] != 1 || s.longest < 0.20 || math.Abs(s.unfinished-s.longest) > 0.01 {
			t.Fatalf("busy/boosted queue: %+v", s)
		}
		held.reject(404)
		high := a.get("queued")
		s = check(queueProgress{adds: 3, taken: 2, done: 1})
		if s.depth["2"] != 1 || s.worked < 0.20 || s.waited < 0.20 {
			t.Fatalf("lost age on promotion: %+v", s)
		}
		high.reject(404)
		a.get("busy").reject(404)
		check(queueProgress{adds: 3, taken: 3, done: 3})
		stopManager(a, syscall.SIGTERM, r, streams["prod"])
	})
	t.Run("active-work-sum-and-maximum", func(t *testing.T) {
		a, addr := observedRequests(t, binary, "--workers=2")
		a.expect("GET", people, nil).ok(personList("root"))
		r := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
		start := time.Now()
		r.sendEvent("ADDED", ownerRoot("left"))
		left := a.get("left")
		time.Sleep(80 * time.Millisecond)
		r.sendEvent("ADDED", ownerRoot("right"))
		right := a.get("right")
		time.Sleep(120 * time.Millisecond)
		s := queueMetrics(t, addr, map[string]queueProgress{"requests": {adds: 2, taken: 2}})["requests"]
		if s.longest < 0.18 || s.longest > time.Since(start).Seconds()+0.1 || s.unfinished < s.longest+0.1 || s.unfinished > 2*s.longest+0.01 {
			t.Fatalf("two unfinished workers: %+v", s)
		}
		left.reject(404)
		right.reject(404)
		done := queueMetrics(t, addr, map[string]queueProgress{"requests": {adds: 2, taken: 2, done: 2}})["requests"]
		if done.worked+0.01 < s.unfinished {
			t.Fatalf("lost work: %+v after %+v", done, s)
		}
		stopManager(a, syscall.SIGTERM, r)
	})
	for mode, flags := range map[string]string{
		"error": "--retry-base-ms=450",
		"after": "--verify-after-ms=450",
		"poll":  "--requeue-until-label=ok=yes --retry-base-ms=450",
	} {
		t.Run("delay-"+mode, func(t *testing.T) {
			t.Parallel()
			a, addr := observedRequests(t, binary, flags)
			a.expect("GET", people, nil).ok(personList("root"))
			r := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
			r.sendEvent("ADDED", ownerRoot("kai"))
			first := a.get("kai")
			legacy := controllerSamples{ready: 1, success: 1}
			if mode == "error" {
				first.reject(503)
				legacy = controllerSamples{ready: 1, errors: 1, retries: 1}
			} else {
				first.ok(ownerRoot("kai"))
			}
			managerMetrics(t, addr, 1, map[string]controllerSamples{"requests": legacy})
			// A timer is a retry, but its item enters depth and adds_total
			// only when it becomes ready.
			queueMetrics(t, addr, map[string]queueProgress{"requests": {adds: 1, retries: 1, taken: 1, done: 1}})
			next := a.get("kai")
			queueMetrics(t, addr, map[string]queueProgress{"requests": {adds: 2, retries: 1, taken: 2, done: 1}})
			next.reject(404)
			s := queueMetrics(t, addr, map[string]queueProgress{"requests": {adds: 2, retries: 1, taken: 2, done: 2}})["requests"]
			if s.waited >= 0.35 {
				t.Fatalf("queue time included 450ms backoff: %+v", s)
			}
			stopManager(a, syscall.SIGTERM, r)
		})
	}
	t.Run("bounded-priorities", func(t *testing.T) {
		a, _, addr := observedManager(t, binary, reader+sharedFlags+priority, true)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("root"))
		r := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
		r.sendEvent("ADDED", item("blocked", "0", 0))
		held := a.get("blocked")
		for n := 1; n <= 32; n++ {
			r.sendEvent("ADDED", item(fmt.Sprintf("key-%d", n), strconv.Itoa(n), n))
		}
		s := queueMetrics(t, addr, map[string]queueProgress{"reader": {adds: 33, taken: 1}})["reader"]
		if len(s.depth) > 26 || s.depth[overflowPriority] == 0 {
			t.Fatalf("unbounded priorities %v", s.depth)
		}
		held.reject(404)
		for n := 32; n > 0; n-- {
			a.get(fmt.Sprintf("key-%d", n)).reject(404)
		}
		s = queueMetrics(t, addr, map[string]queueProgress{"reader": {adds: 33, taken: 33, done: 33}})["reader"]
		if len(s.depth) > 26 {
			t.Fatalf("unbounded priorities after drain %v", s.depth)
		}
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("warmup-skipped-key", func(t *testing.T) {
		a, _, addr := observedManager(t, binary, electionArgs+" --leader-election-warmup --cache", true)
		a.discover(discovery, groupDiscovery, people)
		l, page := warmupInitial(a, url.Values{"labelSelector": {label + "=true"}})
		p := repairTarget("dev")
		page.ok(personList("root", p))
		w := a.watch("root")
		gone := repairTarget("dev")
		gone["metadata"].(object)["resourceVersion"] = "3"
		w.sendEvent("DELETED", gone)
		close(w.done)
		resumed := a.watch("3")
		resumed.ResponseWriter.(http.Flusher).Flush()
		s := queueMetrics(t, addr, map[string]queueProgress{"dev-sync": {adds: 1}})["dev-sync"]
		if s.depth["-100"] != 1 {
			t.Fatalf("pending standby queue: %+v", s)
		}
		l.reject(404)
		create, lease := a.leaseWrite("", "elected", 15, 0, "")
		create.reply(exchange{status: 201, response: lease})
		// The queued key was evicted before activation. It crosses the
		// queue's Get/Done boundary without a reconcile callback.
		queueMetrics(t, addr, map[string]queueProgress{"dev-sync": {adds: 1, taken: 1, done: 1}})
		managerMetrics(t, addr, 1, map[string]controllerSamples{"dev-sync": {ready: 1}})
		stopManager(a, syscall.SIGTERM, resumed)
	})
	for mode, override := range map[string]string{"default": "", "explicit": priority} {
		t.Run("snapshot-vs-live-"+mode, func(t *testing.T) {
			a, _, addr := observedManager(t, binary, electionArgs+" --leader-election-warmup --cache --share-informers"+override, true)
			a.discover(discovery, groupDiscovery, people)
			l, page := warmupInitial(a, url.Values{"labelSelector": {label + "=true"}})
			snapshot := personObject("initial", "1", object{"message": "a"}, nil)
			live := personObject("live", "2", object{"message": "b"}, nil)
			page.ok(personList("root", snapshot))
			w := a.watch("root")
			w.sendEvent("ADDED", live)
			close(w.done)
			resumed := a.watch("2")
			resumed.ResponseWriter.(http.Flusher).Flush()
			s := queueMetrics(t, addr, map[string]queueProgress{"dev-sync": {adds: 2}})["dev-sync"]
			if override == "" {
				if s.depth["-100"] != 1 || s.depth["0"] != 1 {
					t.Fatalf("expected low-priority snapshot and normal live event: %+v", s)
				}
			} else if s.depth["0"] != 2 {
				t.Fatalf("annotation priority defaults to zero on missing values: %+v", s)
			}
			l.reject(404)
			create, lease := a.leaseWrite("", "elected", 15, 0, "")
			create.reply(exchange{status: 201, response: lease})
			if override == "" {
				a.patch("live", "2", object{key: "b"}).ok(live)
				a.patch("initial", "1", object{key: "a"}).ok(snapshot)
			} else {
				a.patch("initial", "1", object{key: "a"}).ok(snapshot)
				a.patch("live", "2", object{key: "b"}).ok(live)
			}
			queueMetrics(t, addr, map[string]queueProgress{"dev-sync": {adds: 2, taken: 2, done: 2}})
			stopManager(a, syscall.SIGTERM, resumed)
		})
	}
}
