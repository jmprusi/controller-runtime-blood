package conformance

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"
)

func checkDrainMetrics(t *testing.T, addr string, active, done int) {
	t.Helper()
	counts := map[webhookCount]int{}
	for _, p := range []string{validatePath, mutatePath, convertPath, auditPath} {
		counts[webhookCount{p, "200"}] = 0
		counts[webhookCount{p, "500"}] = 0
	}
	counts[webhookCount{validatePath, "200"}] = done
	checkWebhookMetrics(t, addr, counts, map[string]int{validatePath: active})
}

func rejectLateWebhook(t *testing.T, w webhook, c *tls.Conn, remaining string) {
	t.Helper()
	if c == nil {
		var err error
		c, err = tls.DialWithDialer(&net.Dialer{Timeout: 250 * time.Millisecond}, "tcp", w.address, w.config)
		if err != nil {
			return
		}
		defer c.Close()
	}
	c.SetDeadline(time.Now().Add(250 * time.Millisecond))
	if _, err := io.WriteString(c, remaining); err != nil {
		return
	}
	if r, err := http.ReadResponse(bufio.NewReader(c), nil); err == nil {
		defer r.Body.Close()
		if r.StatusCode < 400 {
			t.Fatalf("new request admitted during drain: %s", r.Status)
		}
	}
}

// The 100-continue response from pendingReview is the admission barrier.
// Connections still handshaking or waiting for complete HTTP headers have
// not entered the handler, even when they predate the stop.
func TestWebhookDrain(t *testing.T) {
	binary := clientBinary(t)
	config, cert, key := webhookCert(t)
	const (
		flag      = " --webhook-drain-ms="
		manager   = devController + " --watch"
		discovery = "/apis/lab.example/v1"
		release   = " --leader-election-release-on-cancel"
	)
	start := func(t *testing.T, mode, args string) (*reconcileAPI, webhook, string) {
		t.Helper()
		w := webhook{config: config}
		var diag string
		q := startScripted(t, binary, func(s *httptest.Server) []string {
			s.Start()
			https, admin := loopback(t), loopback(t)
			defer https.Close()
			defer admin.Close()
			w.address, diag = https.Addr().String(), admin.Addr().String()
			opts := append([]string{mode, strings.TrimPrefix(s.URL, "http://127.0.0.1:")}, strings.Fields(args)...)
			return append(opts, cert, key, "--webhook-bind-address="+w.address, probeFlag+diag, metricsFlag+diag)
		})
		return &reconcileAPI{queueAPI: q}, w, diag
	}
	signal := func(a *reconcileAPI, sig syscall.Signal) time.Time {
		a.t.Helper()
		begin := time.Now()
		if err := a.cmd.Process.Signal(sig); err != nil {
			a.t.Fatal(err)
		}
		return begin
	}
	idleTLS := func(t *testing.T, w webhook) *tls.Conn {
		t.Helper()
		c, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", w.address, w.config)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	for mode, sig := range map[string]syscall.Signal{"manager": syscall.SIGTERM, "operator": syscall.SIGINT} {
		t.Run(mode+"-in-flight", func(t *testing.T) {
			t.Parallel()
			args := manager
			if mode == "operator" {
				args = "dev --watch"
			}
			a, w, diag := start(t, mode, args+flag+"60000")
			var held []request
			if mode == "operator" {
				a.discover(discovery, greetingDiscovery, greetings)
				a.discover("/api/v1", coreDiscovery, greetings)
				a.expect("GET", greetings, nil).ok(greetingList("roots"))
				a.expect("GET", configsPath, nil).ok(snapshot("items").response)
				streams := a.scopedWatches(map[string]watchScope{"roots": {greetings, false}, "items": {configsPath, false}})
				held = []request{streams["roots"], streams["items"]}
			} else {
				a.discover(discovery, groupDiscovery, people)
				s := a.leaderWatch()
				s.sendEvent("ADDED", ownerRoot("kai"))
				held = []request{s, a.get("kai")}
			}
			checkProbe(t, diag, "GET", "/readyz", 200)
			_, first := w.pendingReview(t)
			_, second := w.pendingReview(t)
			before := idleTLS(t, w)
			header := fmt.Sprintf("POST %s HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Length: 4096\r\nExpect: 100-continue\r\n", validatePath, w.address)
			if _, err := io.WriteString(before, header); err != nil {
				t.Fatal(err)
			}
			checkDrainMetrics(t, diag, 2, 0)
			signal(a, sig)
			for _, r := range held {
				disconnected(t, r)
			}
			checkProbe(t, diag, "GET", "/readyz", 503)
			checkProbe(t, diag, "GET", "/healthz", 200)
			checkDrainMetrics(t, diag, 2, 0)
			rejectLateWebhook(t, w, before, "\r\n")
			rejectLateWebhook(t, w, nil, header+"\r\n")
			first()
			checkDrainMetrics(t, diag, 1, 1)
			second()
			a.finish(false)
			w.checkClosed(t)
		})
	}
	t.Run("single-deadline", func(t *testing.T) {
		t.Parallel()
		a, w, diag := start(t, "manager", manager+flag+"1000")
		a.discover(discovery, groupDiscovery, people)
		stream := a.leaderWatch()
		_, finish := w.pendingReview(t)
		stalled := w.partial(t)
		defer stalled.Close()
		// Waiting before stopping cannot consume the stop budget. The
		// success of the other request must not restart that budget.
		time.Sleep(220 * time.Millisecond)
		checkDrainMetrics(t, diag, 2, 0)
		begin := signal(a, syscall.SIGTERM)
		disconnected(t, stream)
		time.Sleep(600 * time.Millisecond)
		finish()
		checkDrainMetrics(t, diag, 1, 1)
		a.finish(false)
		checkDelay(t, begin, 940*time.Millisecond, 1450*time.Millisecond)
		w.checkClosed(t, stalled)
	})
	t.Run("idle-peers-do-not-delay", func(t *testing.T) {
		t.Parallel()
		a, w, _ := start(t, "manager", manager+flag+"60000")
		a.discover(discovery, groupDiscovery, people)
		stream := a.leaderWatch()
		idle := idleTLS(t, w)
		raw, err := net.DialTimeout("tcp", w.address, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer raw.Close()
		begin := time.Now()
		stopManager(a, syscall.SIGINT, stream)
		checkDelay(t, begin, 0, 1800*time.Millisecond)
		w.checkClosed(t, idle, raw)
	})
	t.Run("handle-stop", func(t *testing.T) {
		t.Parallel()
		a, w, diag := start(t, "manager", manager+flag+"5000 --stop-after-ms=1000")
		a.discover(discovery, groupDiscovery, people)
		stream := a.leaderWatch()
		_, finish := w.pendingReview(t)
		select {
		case <-stream.Context().Done():
		case <-time.After(3 * time.Second):
			t.Fatal("manager timer did not stop the controller")
		}
		checkProbe(t, diag, "GET", "/readyz", 503)
		checkDrainMetrics(t, diag, 1, 0)
		finish()
		a.finish(false)
		w.checkClosed(t)
	})
	t.Run("standby", func(t *testing.T) {
		t.Parallel()
		a, w, diag := start(t, "manager", electionArgs+release+" --retry-period=7"+flag+"60000")
		a.discover(discovery, groupDiscovery, people)
		held := a.leaseGet()
		_, finish := w.pendingReview(t)
		signal(a, syscall.SIGTERM)
		disconnected(t, held)
		checkDrainMetrics(t, diag, 1, 0)
		finish()
		a.finish(false)
	})
	t.Run("release-after-drain", func(t *testing.T) {
		t.Parallel()
		a, w, diag := start(t, "manager", electionArgs+release+flag+"5000")
		a.discover(discovery, groupDiscovery, people)
		a.leaseGet().reject(404)
		create, lease := a.leaseWrite("", "acquired", 15, 0, "")
		create.reply(exchange{status: 201, response: lease})
		stream := a.leaderWatch()
		_, finish := w.pendingReview(t)
		signal(a, syscall.SIGTERM)
		disconnected(t, stream)
		checkDrainMetrics(t, diag, 1, 0)
		select {
		case r := <-a.requests:
			t.Fatalf("%s %s before the last admission response", r.Method, r.URL)
		case <-a.exited:
			t.Fatal("exited before drain")
		case <-time.After(150 * time.Millisecond):
		}
		finish()
		a.leaseGet().ok(existingLease("last", "replica-a", oldTime))
		patch := a.expect("PATCH", leasePath, nil)
		body := readPatch(t, patch.Request)
		meta, _ := body["metadata"].(object)
		spec, _ := body["spec"].(object)
		if meta["resourceVersion"] != "last" || spec["holderIdentity"] != "" || spec["leaseDurationSeconds"] != float64(1) || spec["leaseTransitions"] != float64(7) {
			t.Fatalf("unexpected release %v", body)
		}
		patch.ok(leaseObject("released", spec))
		a.finish(false)
	})
	for _, stage := range []string{"lost-election", "fatal-watch"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			a, w, _ := start(t, "manager", fastElection+release+flag+"60000")
			a.discover(discovery, groupDiscovery, people)
			a.createLease()
			stream := a.leaderWatch()
			stalled, _ := w.pendingReview(t)
			if stage == "lost-election" {
				a.leaseGet().ok(existingLease("other", "replica-b", oldTime))
			} else {
				stream.sendEvent("ERROR", exchange{}.reject(403).response)
				close(stream.done)
			}
			a.finish(true)
			disconnected(t, stream)
			w.checkClosed(t, stalled)
		})
	}
	t.Run("min", func(t *testing.T) {
		a, w, _ := start(t, "manager", manager+flag+"1")
		a.discover(discovery, groupDiscovery, people)
		stopManager(a, syscall.SIGTERM, a.leaderWatch())
		w.checkClosed(t)
	})
	for name, value := range map[string]string{
		"empty": "", "signed": "+10", "negative": "-1", "zero": "0", "above-max": "60001", "overflow": "18446744073709551616", "fraction": "0.5", "units": "1s", "duplicate": "200" + flag + "100",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			a, _, _ := start(t, "manager", manager+flag+value)
			a.finish(true)
		})
	}
	t.Run("missing-webhook", func(t *testing.T) {
		startRuntime(t, binary, "manager", manager+flag+"500", false).finish(true)
	})
	t.Run("missing-watch", func(t *testing.T) {
		a, _, _ := start(t, "operator", "dev"+flag+"500")
		a.finish(true)
	})
	t.Run("standalone", func(t *testing.T) {
		q := startScripted(t, binary, func(s *httptest.Server) []string {
			s.Start()
			port := loopback(t)
			defer port.Close()
			return []string{"webhook", port.Addr().String(), cert, key, "--webhook-drain-ms=500"}
		})
		q.finish(true)
	})
}

// A clean stop cancels ordinary controller work immediately, but the
// protected webhook must keep its Lease until the last response or timeout.
func TestWebhookDrainRenewal(t *testing.T) {
	binary := clientBinary(t)
	config, cert, key := webhookCert(t)
	const release = " --leader-election-release-on-cancel"
	start := func(t *testing.T, election string, leaseSeconds, ms int) (*reconcileAPI, webhook, object, request) {
		t.Helper()
		l := loopback(t)
		w := webhook{address: l.Addr().String(), config: config}
		l.Close()
		args := election + " --webhook-bind-address=" + w.address + " " + cert + " " + key + fmt.Sprintf(" --webhook-drain-ms=%d", ms)
		a := startRuntime(t, binary, "manager", args, true)
		a.discover("/apis/lab.example/v1", groupDiscovery, people)
		a.leaseGet().reject(404)
		create, lease := a.leaseWrite("", "v1", leaseSeconds, 0, "")
		create.reply(exchange{status: 201, response: lease})
		return a, w, lease, a.leaderWatch()
	}
	stop := func(a *reconcileAPI, worker request) time.Time {
		a.t.Helper()
		now := time.Now()
		if err := a.cmd.Process.Signal(syscall.SIGTERM); err != nil {
			a.t.Fatal(err)
		}
		disconnected(a.t, worker)
		return now
	}
	stillActive := func(t *testing.T, r request) {
		t.Helper()
		select {
		case <-r.Context().Done():
			t.Fatal("canceled active renewal while webhook was draining")
		case <-time.After(100 * time.Millisecond):
		}
	}
	for _, stage := range []string{"keep", "release", "already-renewing", "release-holder-changed"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			flags := fastElection
			doRelease := strings.HasPrefix(stage, "release")
			if doRelease {
				flags += release
			}
			a, w, lease, stream := start(t, flags, 3, 60000)
			_, finish := w.pendingReview(t)
			var get request
			if stage == "already-renewing" {
				get = a.leaseGet()
			}
			stop(a, stream)
			if get.Request == nil {
				get = a.leaseGet()
			}
			stillActive(t, get)
			get.ok(lease)
			acquired := lease["spec"].(object)["acquireTime"].(string)
			renew, next := a.leaseWrite("v1", "v2", 3, 0, acquired)
			renew.ok(next)
			// A second tick must be scheduled even while draining, through
			// a fresh window beyond the original two-second renewal budget.
			a.leaseGet().ok(next)
			again, latest := a.leaseWrite("v2", "v3", 3, 0, acquired)
			again.ok(latest)
			finish()
			if doRelease {
				read := a.leaseGet()
				if stage == "release-holder-changed" {
					read.ok(existingLease("v4", "replica-b", futureTime))
				} else {
					read.ok(latest)
					patch := a.expect("PATCH", leasePath, nil)
					body := readPatch(t, patch.Request)
					meta, _ := body["metadata"].(object)
					spec, _ := body["spec"].(object)
					if meta["resourceVersion"] != "v3" || spec["holderIdentity"] != "" || spec["leaseDurationSeconds"] != float64(1) || spec["leaseTransitions"] != float64(0) {
						t.Fatalf("invalid post-drain release %v", body)
					}
					patch.ok(leaseObject("released", spec))
				}
			}
			a.finish(false)
		})
	}
	for _, stage := range []string{"changed-holder", "missing", "forbidden", "renewal-deadline"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			a, w, _, stream := start(t, fastElection+release, 3, 60000)
			stalled, _ := w.pendingReview(t)
			stop(a, stream)
			get := a.leaseGet()
			switch stage {
			case "changed-holder":
				get.ok(existingLease("v2", "replica-b", futureTime))
			case "missing":
				get.reject(404)
			case "forbidden":
				get.reject(403)
			case "renewal-deadline":
				stillActive(t, get)
			}
			// No takeover, renewal writes or release after loss.
			a.finish(true)
			disconnected(t, get)
			w.checkClosed(t, stalled)
		})
	}
	for _, stage := range []string{"drain-deadline", "last-response"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			// Leave room between the two independent timers. The 500ms drain
			// starts only after the first renewal GET reaches this fixture.
			const longer = electionArgs + " --lease-duration=6 --renew-deadline=5 --retry-period=1"
			a, w, _, stream := start(t, longer, 6, 500)
			synced := time.Now()
			stalled, finish := w.pendingReview(t)
			read := a.leaseGet()
			begin := stop(a, stream)
			t.Cleanup(func() {
				if t.Failed() {
					t.Logf("watch to signal %s, signal to exit %s", begin.Sub(synced), time.Since(begin))
				}
			})
			stillActive(t, read)
			if stage == "last-response" {
				finish()
			}
			a.finish(false)
			disconnected(t, read)
			if stage == "drain-deadline" {
				checkDelay(t, begin, 455*time.Millisecond, 900*time.Millisecond)
				w.checkClosed(t, stalled)
			}
		})
	}
}
