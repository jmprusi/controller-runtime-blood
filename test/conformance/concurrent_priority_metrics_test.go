package conformance

import (
	"bytes"
	"maps"
	"net/url"
	"strconv"
	"syscall"
	"testing"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// Observe depth while one or more live HTTP requests block the workers.
// Only a distinct ready offer increments adds_total. A promotion changes
// the class of an existing offer, including one locked behind an active key.
func TestConcurrentPriorityMetrics(t *testing.T) {
	binary := clientBinary(t)
	const (
		bare       = " --concurrent-queue-metrics"
		flag       = bare + "=priority"
		driver     = " --concurrent-priority-queue="
		rank       = "ops.example/rank"
		annotation = " --priority-annotation=" + rank
		group      = "/apis/lab.example/v1"
		requests   = "requests"
		snapshot   = "dev-sync"
		projection = "assignments"
		typed      = projection + "/typed"
		manager    = devController + sharedFlags + driver + snapshot + flag + annotation
	)
	type depths = map[string]int
	row := func(name, rv, priority string) object {
		p := personObject(name, rv, object{"message": name + rv}, object{rank: priority})
		p["metadata"].(object)["uid"] = "id-" + name
		return p
	}
	check := func(t *testing.T, addr, controller string, p queueProgress, want depths) {
		t.Helper()
		got := queueMetrics(t, addr, map[string]queueProgress{controller: p})[controller].depth
		if !maps.Equal(got, want) {
			t.Fatalf("%s depth %v, want %v", controller, got, want)
		}
	}
	for _, name := range []string{requests, snapshot} {
		t.Run(name+"-promotions", func(t *testing.T) {
			t.Parallel()
			var a *reconcileAPI
			var addr string
			if name == requests {
				a, addr = observedRequests(t, binary, driver+requests+annotation+flag)
				a.expect("GET", people, nil).ok(personList("start"))
			} else {
				a, _, addr = observedManager(t, binary, manager, true)
				a.discover(group, groupDiscovery, people)
				a.page("").ok(personList("start"))
			}
			watch := func(rv string) request {
				return a.scopedWatches(map[string]watchScope{rv: {people, name == snapshot}})[rv]
			}
			issue := func(target, rv string) request {
				t.Helper()
				if name == requests {
					return a.get(target)
				}
				return a.patch(target, rv, object{key: target + rv})
			}
			w := watch("start")
			check(t, addr, name, queueProgress{}, depths{})
			w.sendEvent("ADDED", row("busy", "1", "0"))
			held := issue("busy", "1")
			w.sendEvent("ADDED", row("queued", "2", "-4"))
			w.sendEvent("MODIFIED", row("busy", "3", "2"))
			check(t, addr, name, queueProgress{adds: 3, taken: 1}, depths{"0": 0, "-4": 1, "2": 1})
			w.sendEvent("MODIFIED", row("queued", "4", "9"))
			w.sendEvent("MODIFIED", row("queued", "5", "-8"))
			w.sendEvent("MODIFIED", row("busy", "6", "12"))
			w.sendEvent("MODIFIED", row("busy", "7", "-7"))
			w.sendEvent("ADDED", row("peer", "8", "9"))
			// Require the last cursor before scraping. The lower reoffers must
			// neither create a series nor displace the greatest admitted rank.
			close(w.done)
			next := watch("8")
			want := depths{"0": 0, "-4": 0, "2": 0, "9": 2, "12": 1}
			check(t, addr, name, queueProgress{adds: 4, taken: 1}, want)
			held.ok(row("busy", "1", "0"))
			busy := issue("busy", "7")
			want["12"] = 0
			check(t, addr, name, queueProgress{adds: 4, taken: 2, done: 1}, want)
			busy.ok(row("busy", "7", "-7"))
			queued := issue("queued", "5")
			want["9"] = 1
			check(t, addr, name, queueProgress{adds: 4, taken: 3, done: 2}, want)
			queued.ok(row("queued", "5", "-8"))
			peer := issue("peer", "8")
			want["9"] = 0
			check(t, addr, name, queueProgress{adds: 4, taken: 4, done: 3}, want)
			stopManager(a, syscall.SIGTERM, next, peer)
		})
	}
	t.Run("initial-to-live", func(t *testing.T) {
		a, addr := observedRequests(t, binary, flag+driver+requests)
		a.expect("GET", people, nil).ok(personList("start", ownerRoot("busy"), ownerRoot("pending")))
		held, w := a.receive("GET", "worker or watch"), a.receive("GET", "watch or worker")
		if held.URL.Path == people {
			held, w = w, held
		}
		if held.Method != "GET" || held.URL.Path != people+"/busy" || w.Method != "GET" || w.URL.Path != people {
			t.Fatalf("unexpected worker %s or watch %s", held.URL, w.URL)
		}
		a.checkRequest(held, nil)
		a.checkRequest(w, url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {"start"}})
		check(t, addr, requests, queueProgress{adds: 2, taken: 1}, depths{"-100": 1})
		w.sendEvent("MODIFIED", row("pending", "3", "80"))
		w.sendEvent("MODIFIED", row("busy", "4", "90"))
		// With no annotation policy, both new offers use the live class.
		check(t, addr, requests, queueProgress{adds: 3, taken: 1}, depths{"-100": 0, "0": 2})
		held.reject(404)
		a.get("pending").reject(404)
		last := a.get("busy")
		check(t, addr, requests, queueProgress{adds: 3, taken: 3, done: 2}, depths{"-100": 0, "0": 0})
		stopManager(a, syscall.SIGTERM, w, last)
	})
	t.Run("locked-key-with-two-workers", func(t *testing.T) {
		a, addr := observedRequests(t, binary, flag+driver+requests+annotation+" --workers=2")
		a.expect("GET", people, nil).ok(personList("root"))
		w := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
		w.sendEvent("ADDED", row("busy", "1", "0"))
		held := a.get("busy")
		w.sendEvent("MODIFIED", row("busy", "2", "-3"))
		w.sendEvent("MODIFIED", row("busy", "3", "17"))
		w.sendEvent("MODIFIED", row("busy", "4", "1"))
		w.sendEvent("ADDED", row("peer", "5", "-2"))
		peer := a.get("peer")
		want := depths{"0": 0, "-3": 0, "17": 1, "-2": 0}
		check(t, addr, requests, queueProgress{adds: 3, taken: 2}, want)
		held.reject(404)
		follow := a.get("busy")
		want["17"] = 0
		check(t, addr, requests, queueProgress{adds: 3, taken: 3, done: 1}, want)
		stopManager(a, syscall.SIGTERM, w, peer, follow)
	})
	t.Run("typed-dirty-retry", func(t *testing.T) {
		l := loopback(t)
		addr := l.Addr().String()
		l.Close()
		a := startRuntime(t, binary, projection, "dev --watch"+driver+typed+flag+annotation+" "+metricsFlag+addr, false)
		a.discover(group, assignmentDiscovery, configsPath)
		offer := func(id int, target, priority string) object {
			rv := strconv.Itoa(id)
			p := assignmentRoot("source-"+rv, rv, target, 7)
			p["metadata"].(object)["annotations"] = object{rank: priority}
			return p
		}
		a.expect("GET", assignmentPath, nil).ok(assignmentList("start", offer(1, "busy", "30")))
		w, held := assignmentBootstrap(a, "start", "busy", true)
		// Complete each projection before offering another independently
		// ranked source. Three new sources address the same active typed key.
		step := func(count int, stage queueProgress, want depths) {
			t.Helper()
			p := queueProgress{adds: count, taken: count, done: count}
			got := queueMetrics(t, addr, map[string]queueProgress{projection: p, typed: stage})
			if !maps.Equal(got[typed].depth, want) {
				t.Fatalf("typed depth %v, want %v", got[typed].depth, want)
			}
		}
		step(1, queueProgress{adds: 1, taken: 1}, depths{"30": 0})
		w.sendEvent("ADDED", offer(2, "busy", "-4"))
		step(2, queueProgress{adds: 2, taken: 1}, depths{"30": 0, "-4": 1})
		w.sendEvent("ADDED", offer(3, "busy", "10"))
		step(3, queueProgress{adds: 2, taken: 1}, depths{"30": 0, "-4": 0, "10": 1})
		w.sendEvent("ADDED", offer(4, "busy", "1"))
		step(4, queueProgress{adds: 2, taken: 1}, depths{"30": 0, "-4": 0, "10": 1})
		w.sendEvent("ADDED", offer(5, "peer", "20"))
		want := depths{"30": 0, "-4": 0, "10": 1, "20": 1}
		step(5, queueProgress{adds: 3, taken: 1}, want)
		// A retry preserves the high attempt priority. It promotes the
		// dirty item ahead of the peer without adding another ready item.
		held.reject(503)
		retry := a.get("busy")
		want["10"] = 0
		step(5, queueProgress{adds: 3, taken: 2, done: 1, retries: 1}, want)
		retry.reject(404)
		peer := a.get("peer")
		want["20"] = 0
		step(5, queueProgress{adds: 3, taken: 3, done: 2, retries: 1}, want)
		stopManager(a, syscall.SIGTERM, w, peer)
	})
	t.Run("retire-before-webhook-drain", func(t *testing.T) {
		cfg, cert, tlsKey := webhookCert(t)
		l := loopback(t)
		w := webhook{address: l.Addr().String(), config: cfg}
		l.Close()
		args := manager + " --graceful-shutdown-timeout-ms=5000 --webhook-bind-address=" + w.address + " " + cert + " " + tlsKey
		a, _, addr := observedManager(t, binary, args, false)
		a.discover(group, groupDiscovery, people)
		stream := a.leaderWatch()
		stream.sendEvent("ADDED", row("busy", "2", "4"))
		worker := a.patch("busy", "2", object{key: "busy2"})
		stream.sendEvent("MODIFIED", row("busy", "3", "7"))
		stream.sendEvent("ADDED", row("pending", "4", "-8"))
		check(t, addr, snapshot, queueProgress{adds: 3, taken: 1}, depths{"4": 0, "7": 1, "-8": 1})
		_, finishReview := w.pendingReview(t)
		if err := a.cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		disconnected(t, worker)
		disconnected(t, stream)
		checkDrainMetrics(t, addr, 1, 0)
		// The worker has joined. No pending entry may survive in depth
		// and discarded work must not manufacture waits or erase adds.
		checkRetiredPriorityDepth(t, addr, snapshot, depths{"4": 0, "7": 0, "-8": 0}, 3, 1)
		finishReview()
		a.finish(false)
	})
	const listener = " " + metricsFlag + "127.0.0.1:12345"
	for host, args := range map[string][2]string{
		requests:   {personVersion + " Person dev --watch", driver + requests},
		"manager":  {devController + sharedFlags, driver + snapshot},
		projection: {"dev --watch", driver + typed},
	} {
		for name, extra := range map[string]string{
			"without-driver":     flag + listener,
			"without-listener":   flag + args[1],
			"disabled-listener":  args[1] + flag + " " + metricsFlag + "0",
			"twice":              args[1] + flag + flag + listener,
			"bare-then-priority": bare + args[1] + flag + listener,
			"priority-then-bare": flag + args[1] + bare + listener,
			"empty":              args[1] + bare + "=" + listener,
			"unknown":            args[1] + bare + "=Priority" + listener,
		} {
			t.Run("invalid-"+host+"-"+name, func(t *testing.T) { startRuntime(t, binary, host, args[0]+extra, false).finish(true) })
		}
	}
	for host, args := range map[string]string{
		requests:  personVersion + " Person dev --watch --concurrent-queue=requests",
		"manager": devController + sharedFlags + " --concurrent-queue=dev-sync",
	} {
		t.Run("invalid-"+host+"-fifo", func(t *testing.T) { startRuntime(t, binary, host, args+flag+listener, false).finish(true) })
	}
}

// A retired queue can have fewer starts than adds. Check the same identity
// and series after retirement, without applying the live queue equation.
func checkRetiredPriorityDepth(t *testing.T, addr, name string, want map[string]int, adds, taken int) {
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
	for _, metric := range []string{"depth", "unfinished_work_seconds", "longest_running_processor_seconds", "adds_total", "queue_duration_seconds"} {
		samples := families["workqueue_"+metric].GetMetric()
		count := 1
		if metric == "depth" {
			count = len(want)
		}
		if len(samples) != count {
			t.Fatalf("retired %s has %d samples, want %d", metric, len(samples), count)
		}
		seen := map[string]bool{}
		for _, s := range samples {
			labels := map[string]string{}
			for _, l := range s.Label {
				labels[l.GetName()] = l.GetValue()
			}
			expected := map[string]string{"name": name, "controller": name}
			if metric == "depth" {
				p := labels["priority"]
				if _, ok := want[p]; !ok || seen[p] {
					t.Fatalf("unexpected retired priority %q", p)
				}
				expected["priority"] = p
				seen[p] = true
			}
			if len(s.Label) != len(expected) || !maps.Equal(labels, expected) {
				t.Fatalf("unexpected retired %s labels %v", metric, labels)
			}
			switch metric {
			case "adds_total":
				if s.Counter == nil || s.Counter.GetValue() != float64(adds) {
					t.Fatalf("retired adds %v", s)
				}
			case "queue_duration_seconds":
				if s.Histogram == nil || s.Histogram.GetSampleCount() != uint64(taken) {
					t.Fatalf("retired queue waits %v", s)
				}
			default:
				if s.Gauge == nil || s.Gauge.GetValue() != 0 {
					t.Fatalf("retired %s gauge %v", metric, s)
				}
			}
		}
	}
}
