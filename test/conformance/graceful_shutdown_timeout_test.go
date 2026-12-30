package conformance

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The manager deadline starts at cancellation, includes every admitted
// request, and fails the run if it expires before graceful shutdown finishes.
// The optional webhook-specific cutoff can still complete shutdown cleanly.
func TestGracefulShutdownTimeout(t *testing.T) {
	binary := clientBinary(t)
	config, cert, key := webhookCert(t)
	const (
		flag      = " --graceful-shutdown-timeout-ms="
		manager   = devController + " --watch"
		discovery = "/apis/lab.example/v1"
		timeout   = "graceful shutdown timeout"
	)
	start := func(t *testing.T, mode, opts string) (*reconcileAPI, webhook, string) {
		t.Helper()
		h, d := loopback(t), loopback(t)
		w, diag := webhook{address: h.Addr().String(), config: config}, d.Addr().String()
		h.Close()
		d.Close()
		opts += " --webhook-bind-address=" + w.address + " " + cert + " " + key + " " + probeFlag + diag + " " + metricsFlag + diag
		a := startRuntime(t, binary, mode, opts, false)
		return a, w, diag
	}
	stop := func(a *reconcileAPI, sig syscall.Signal, streams ...request) time.Time {
		a.t.Helper()
		begin := time.Now()
		if err := a.cmd.Process.Signal(sig); err != nil {
			a.t.Fatal(err)
		}
		for _, r := range streams {
			disconnected(a.t, r)
		}
		return begin
	}
	draining := func(t *testing.T, diag string, pending, done int) {
		t.Helper()
		checkProbe(t, diag, "GET", "/readyz", 503)
		checkProbe(t, diag, "GET", "/healthz", 200)
		checkDrainMetrics(t, diag, pending, done)
	}
	finish := func(a *reconcileAPI, expired bool) {
		a.t.Helper()
		a.finish(expired)
		if strings.Contains(string(a.output), timeout) != expired {
			a.t.Fatalf("expected shutdown timeout=%t, got %q", expired, a.output)
		}
	}

	t.Run("manager-no-webhook", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", manager+flag+"300000", false)
		a.discover(discovery, groupDiscovery, people)
		stream := a.leaderWatch()
		stream.sendEvent("ADDED", ownerRoot("in-flight"))
		begin := stop(a, syscall.SIGTERM, stream, a.get("in-flight"))
		finish(a, false)
		checkDelay(t, begin, 0, 1800*time.Millisecond)
	})
	t.Run("manager-handle-no-webhook", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", manager+" --stop-after-ms=700"+flag+"300000", false)
		a.discover(discovery, groupDiscovery, people)
		list := a.page("")
		finish(a, false)
		disconnected(t, list)
	})
	for mode, args := range map[string]string{
		"operator": "dev", "requests": personVersion + " Person dev", "assignments": "dev", "rollout": "dev",
	} {
		t.Run(mode+"-no-webhook", func(t *testing.T) {
			t.Parallel()
			a := startRuntime(t, binary, mode, args+" --watch"+flag+"5000", false)
			path := discovery
			if mode == "rollout" {
				path = "/apis/apps/v1"
			}
			held := a.expect("GET", path, nil)
			stop(a, syscall.SIGTERM, held)
			finish(a, false)
		})
		t.Run(mode+"-no-watch", func(t *testing.T) {
			startRuntime(t, binary, mode, args+flag+"5000", false).finish(true)
		})
	}
	for stage, budget := range map[string]string{"operator-completes-review": "300000", "operator-timeout": "750"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			a, w, diag := start(t, "operator", "dev --watch"+flag+budget)
			a.discover(discovery, greetingDiscovery, greetings)
			a.discover("/api/v1", coreDiscovery, greetings)
			a.expect("GET", greetings, nil).ok(greetingList("roots"))
			a.expect("GET", configsPath, nil).ok(snapshot("items").response)
			streams := a.scopedWatches(map[string]watchScope{"roots": {greetings, false}, "items": {configsPath, false}})
			checkProbe(t, diag, "GET", "/readyz", 200)
			held, complete := w.pendingReview(t)
			begin := stop(a, syscall.SIGINT, streams["roots"], streams["items"])
			draining(t, diag, 1, 0)
			if stage == "operator-timeout" {
				finish(a, true)
				checkDelay(t, begin, 690*time.Millisecond, 1500*time.Millisecond)
				w.checkClosed(t, held)
				return
			}
			complete()
			finish(a, false)
			w.checkClosed(t)
		})
	}
	t.Run("empty-drain", func(t *testing.T) {
		t.Parallel()
		a, w, _ := start(t, "manager", manager+flag+"300000")
		a.discover(discovery, groupDiscovery, people)
		begin := stop(a, syscall.SIGTERM, a.leaderWatch())
		finish(a, false)
		checkDelay(t, begin, 0, 1800*time.Millisecond)
		w.checkClosed(t)
	})
	t.Run("single-budget", func(t *testing.T) {
		t.Parallel()
		a, w, diag := start(t, "manager", manager+flag+"1500")
		a.discover(discovery, groupDiscovery, people)
		stream := a.leaderWatch()
		_, complete := w.pendingReview(t)
		held, _ := w.pendingReview(t)
		checkProbe(t, diag, "GET", "/readyz", 200)
		checkDrainMetrics(t, diag, 2, 0)
		// Neither time spent running before the signal nor completion of
		// the first review changes the deadline for the remaining one.
		time.Sleep(300 * time.Millisecond)
		begin := stop(a, syscall.SIGTERM, stream)
		draining(t, diag, 2, 0)
		time.Sleep(850 * time.Millisecond)
		complete()
		draining(t, diag, 1, 1)
		finish(a, true)
		checkDelay(t, begin, 1430*time.Millisecond, 2100*time.Millisecond)
		w.checkClosed(t, held)
	})
	for _, tc := range []struct {
		name          string
		global, local int
		expired       bool
	}{
		{"webhook-earlier", 5000, 650, false},
		{"global-earlier", 650, 5000, true},
		{"both-equal", 650, 650, true},
		{"minimum", 1, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := manager + fmt.Sprintf("%s%d", flag, tc.global)
			if tc.local != 0 {
				opts += fmt.Sprintf(" --webhook-drain-ms=%d", tc.local)
			}
			a, w, _ := start(t, "manager", opts)
			a.discover(discovery, groupDiscovery, people)
			stream := a.leaderWatch()
			held, _ := w.pendingReview(t)
			begin := stop(a, syscall.SIGINT, stream)
			finish(a, tc.expired)
			if tc.local != 0 {
				checkDelay(t, begin, 600*time.Millisecond, 1400*time.Millisecond)
			}
			w.checkClosed(t, held)
		})
	}
	t.Run("handle-stop-times-out", func(t *testing.T) {
		t.Parallel()
		a, w, diag := start(t, "manager", manager+" --stop-after-ms=1100"+flag+"750")
		a.discover(discovery, groupDiscovery, people)
		stream := a.leaderWatch()
		held, _ := w.pendingReview(t)
		select {
		case <-stream.Context().Done():
		case <-time.After(3 * time.Second):
			t.Fatal("manager timer did not initiate shutdown")
		}
		begin := time.Now()
		draining(t, diag, 1, 0)
		finish(a, true)
		checkDelay(t, begin, 600*time.Millisecond, 1550*time.Millisecond)
		w.checkClosed(t, held)
	})
	for _, stage := range []string{"renew-then-release", "renew-then-timeout", "lose-during-drain"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			const elect = electionArgs + " --lease-duration=6 --renew-deadline=5 --retry-period=1 --leader-election-release-on-cancel"
			a, w, diag := start(t, "manager", elect+flag+"1700")
			a.discover(discovery, groupDiscovery, people)
			a.leaseGet().reject(404)
			create, lease := a.leaseWrite("", "v1", 6, 0, "")
			create.reply(exchange{status: 201, response: lease})
			stream := a.leaderWatch()
			held, complete := w.pendingReview(t)
			begin := stop(a, syscall.SIGTERM, stream)
			draining(t, diag, 1, 0)
			read := a.leaseGet()
			if stage == "lose-during-drain" {
				read.ok(existingLease("other", "replica-b", futureTime))
				a.finish(true)
				if strings.Contains(string(a.output), timeout) {
					t.Fatalf("lost leadership reported as timeout: %q", a.output)
				}
				w.checkClosed(t, held)
				return
			}
			read.ok(lease)
			acquired := lease["spec"].(object)["acquireTime"].(string)
			renew, latest := a.leaseWrite("v1", "v2", 6, 0, acquired)
			renew.ok(latest)
			draining(t, diag, 1, 0)
			if stage == "renew-then-timeout" {
				// No final release read or write after a forced stop.
				finish(a, true)
				checkDelay(t, begin, 1620*time.Millisecond, 2500*time.Millisecond)
				w.checkClosed(t, held)
				return
			}
			complete()
			a.leaseGet().ok(latest)
			patch := a.expect("PATCH", leasePath, nil)
			body := readPatch(t, patch.Request)
			meta, _ := body["metadata"].(object)
			spec, _ := body["spec"].(object)
			if meta["resourceVersion"] != "v2" || spec["holderIdentity"] != "" || spec["leaseDurationSeconds"] != float64(1) || spec["leaseTransitions"] != float64(0) {
				t.Fatalf("unexpected release %v", body)
			}
			patch.ok(leaseObject("released", spec))
			finish(a, false)
		})
	}
	for name, value := range map[string]string{
		"empty": "", "signed": "+10", "negative": "-1", "zero": "0", "above-max": "300001", "overflow": "18446744073709551616", "fraction": "1.5", "units": "1s", "duplicate": "500" + flag + "1000",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", manager+flag+value, false).finish(true)
		})
	}
	t.Run("manager-no-watch", func(t *testing.T) {
		startRuntime(t, binary, "manager", devController+flag+"500", false).finish(true)
	})
	t.Run("standalone-webhook", func(t *testing.T) {
		q := startScripted(t, binary, func(s *httptest.Server) []string {
			s.Start()
			port := loopback(t)
			defer port.Close()
			return []string{"webhook", port.Addr().String(), cert, key, strings.TrimSpace(flag) + "500"}
		})
		q.finish(true)
	})
}
