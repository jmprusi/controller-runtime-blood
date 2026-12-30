package conformance

import (
	"net/http"
	"syscall"
	"testing"
	"time"
)

func expectLeaseRelease(a *reconcileAPI, rv string, transitions int) (request, object) {
	a.t.Helper()
	r := a.expect("PATCH", leasePath, nil)
	body := readPatch(a.t, r.Request)
	meta, _ := body["metadata"].(object)
	spec, _ := body["spec"].(object)
	if len(body) != 2 || len(meta) != 1 || meta["resourceVersion"] != rv || len(spec) != 5 || spec["holderIdentity"] != "" || spec["leaseDurationSeconds"] != float64(1) || spec["leaseTransitions"] != float64(transitions) {
		a.t.Fatalf("wrong conditional release %v", body)
	}
	stamp, _ := spec["renewTime"].(string)
	when, err := time.Parse("2006-01-02T15:04:05.000000Z", stamp)
	if err != nil || time.Since(when).Abs() > time.Minute || spec["acquireTime"] != stamp {
		a.t.Fatalf("unexpected release timestamps %v", spec)
	}
	return r, leaseObject("released", spec)
}

func TestManagerElectionRelease(t *testing.T) {
	binary := clientBinary(t)
	const (
		opt       = " --leader-election-release-on-cancel"
		enabled   = fastElection + opt
		discovery = "/apis/lab.example/v1"
		self      = "replica-a"
	)
	start := func(t *testing.T, args string, tls bool) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", args, tls)
		a.discover(discovery, groupDiscovery, people)
		return a
	}
	cancel := func(a *reconcileAPI, sig syscall.Signal, held ...request) request {
		a.t.Helper()
		if err := a.cmd.Process.Signal(sig); err != nil {
			a.t.Fatal(err)
		}
		read := a.leaseGet()
		// The release read is separate from the canceled manager requests.
		// Leave it unanswered while checking that work has shut down.
		for _, r := range held {
			disconnected(a.t, r)
		}
		return read
	}
	for mode, sig := range map[string]syscall.Signal{"interrupt": syscall.SIGINT, "tls-terminate": syscall.SIGTERM} {
		t.Run(mode, func(t *testing.T) {
			a := start(t, enabled, sig == syscall.SIGTERM)
			a.createLease()
			stream := a.leaderWatch()
			stream.sendEvent("ADDED", ownerRoot("kai"))
			worker := a.get("kai")
			read := cancel(a, sig, stream, worker)
			// Metadata could change while this process holds the Lease. Patch
			// against the version observed during shutdown.
			read.ok(existingLease("last+/=", self, oldTime))
			patch, ack := expectLeaseRelease(a, "last+/=", 7)
			patch.ok(ack)
			a.finish(false)
		})
	}
	t.Run("cohost", func(t *testing.T) {
		config, cert, key := webhookCert(t)
		l := loopback(t)
		w := webhook{l.Addr().String(), config, &http.Client{Transport: &http.Transport{TLSClientConfig: config, DisableKeepAlives: true}, Timeout: 3 * time.Second}}
		l.Close()
		a := start(t, enabled+" --webhook-bind-address="+w.address+" "+cert+" "+key, false)
		a.createLease()
		stream := a.leaderWatch()
		w.checkReviews(t)
		partial := w.partial(t)
		defer partial.Close()
		read := cancel(a, syscall.SIGTERM, stream)
		read.ok(existingLease("fresh", self, oldTime))
		patch, ack := expectLeaseRelease(a, "fresh", 7)
		patch.ok(ack)
		a.finish(false)
		w.checkClosed(t, partial)
	})
	for _, stage := range []string{"same", "moved", "second-conflict", "forbidden", "failed", "embedded-conflict", "wrong-reason", "wrong-code"} {
		t.Run("patch-"+stage, func(t *testing.T) {
			a := start(t, enabled, false)
			first := a.createLease()
			cancel(a, syscall.SIGTERM, a.leaderWatch()).ok(first)
			patch, _ := expectLeaseRelease(a, "v1", 0)
			switch stage {
			case "forbidden":
				patch.reject(403)
			case "failed":
				patch.reject(503)
			case "embedded-conflict", "wrong-reason", "wrong-code":
				err := exchange{}.reject(409)
				switch stage {
				case "embedded-conflict":
					err.status = 403
				case "wrong-code":
					err.response["code"] = 403
				case "wrong-reason":
					err.response["reason"] = "AlreadyExists"
				}
				patch.reply(err)
			default:
				patch.reject(409)
				read := a.leaseGet()
				if stage == "moved" {
					read.ok(existingLease("v2", "replica-b", oldTime))
				} else {
					read.ok(existingLease("v2", self, oldTime))
					retry, ack := expectLeaseRelease(a, "v2", 7)
					if stage == "second-conflict" {
						retry.reject(409)
					} else {
						retry.ok(ack)
					}
				}
			}
			a.finish(false)
		})
	}
	for _, stage := range []string{"absent", "denied", "new-holder", "malformed", "empty-holder", "missing-rv"} {
		t.Run("read-"+stage, func(t *testing.T) {
			a := start(t, enabled, false)
			a.createLease()
			read := cancel(a, syscall.SIGINT, a.leaderWatch())
			switch stage {
			case "absent":
				read.reject(404)
			case "denied":
				read.reject(403)
			case "new-holder":
				read.ok(existingLease("v2", "replica-b", oldTime))
			case "empty-holder":
				read.ok(existingLease("v2", "", oldTime))
			case "missing-rv":
				read.ok(existingLease("", self, oldTime))
			case "malformed":
				bad := existingLease("v2", self, oldTime)
				bad["metadata"].(object)["name"] = "wrong"
				read.ok(bad)
			}
			a.finish(false)
		})
	}
	t.Run("pending-discovery", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", enabled, false)
		stopManager(a, syscall.SIGTERM, a.expect("GET", discovery, nil))
	})
	t.Run("unconfirmed-create", func(t *testing.T) {
		a := start(t, enabled, false)
		a.leaseGet().reject(404)
		pending, _ := a.leaseWrite("", "v1", 3, 0, "")
		stopManager(a, syscall.SIGINT, pending)
	})
	t.Run("standby", func(t *testing.T) {
		a := start(t, enabled, false)
		a.leaseGet().ok(existingLease("v2", "replica-b", oldTime))
		stopManager(a, syscall.SIGINT)
	})
	t.Run("controller-failed", func(t *testing.T) {
		a := start(t, enabled, false)
		a.createLease()
		a.page("").reject(403)
		a.finish(true)
	})
	t.Run("leadership-lost", func(t *testing.T) {
		t.Parallel()
		a := start(t, enabled, false)
		a.createLease()
		stream := a.leaderWatch()
		a.leaseGet().ok(existingLease("v2", "replica-b", oldTime))
		a.finish(true)
		disconnected(t, stream)
	})
	t.Run("remaining-deadline", func(t *testing.T) {
		t.Parallel()
		a := start(t, enabled, false)
		a.createLease()
		stream := a.leaderWatch()
		renew := a.leaseGet()
		// Renewal is still waiting for its GET one second into a two-second
		// deadline. A separate two-second budget would outlive the Lease.
		before := time.Now()
		read := cancel(a, syscall.SIGTERM, stream, renew)
		a.finish(false)
		checkDelay(t, before, 500*time.Millisecond, 1700*time.Millisecond)
		disconnected(t, read)
	})
	t.Run("timeout", func(t *testing.T) {
		t.Parallel()
		a := start(t, electionArgs+opt, false)
		a.leaseGet().reject(404)
		create, first := a.leaseWrite("", "v1", 15, 0, "")
		create.reply(exchange{status: 201, response: first})
		stream := a.leaderWatch()
		before := time.Now()
		read := cancel(a, syscall.SIGTERM, stream)
		time.Sleep(650 * time.Millisecond)
		read.ok(first)
		patch, _ := expectLeaseRelease(a, "v1", 0)
		a.finish(false)
		checkDelay(t, before, 1700*time.Millisecond, 2450*time.Millisecond)
		disconnected(t, patch)
	})
	for name, flags := range map[string]string{
		"without-election": devController + " --watch" + opt,
		"assigned":         enabled + "=true", "duplicate": enabled + opt,
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", flags, false).finish(true) })
	}
}
