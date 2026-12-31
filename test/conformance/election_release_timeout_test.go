package conformance

import (
	"net"
	"strings"
	"syscall"
	"testing"
	"time"
)

// A forced stop remains an error. When explicitly enabled it can relinquish
// a still-owned lock, but only after the workers and serving tasks have joined.
func TestLeaderElectionReleaseOnTimeout(t *testing.T) {
	binary := clientBinary(t)
	config, cert, key := webhookCert(t)
	const (
		release   = " --leader-election-release-on-cancel"
		opt       = " --leader-election-release-on-timeout"
		grace     = " --graceful-shutdown-timeout-ms="
		timeout   = "graceful shutdown timeout"
		elected   = electionArgs + " --lease-duration=9 --renew-deadline=7 --retry-period=4" + opt + release
		discovery = "/apis/lab.example/v1"
		self      = "replica-a"
	)
	cohost := func(t *testing.T, opts string) (*reconcileAPI, webhook, string) {
		t.Helper()
		l := loopback(t)
		w := webhook{address: l.Addr().String(), config: config}
		l.Close()
		a, diag, _ := observedManager(t, binary, opts+" --webhook-bind-address="+w.address+" "+cert+" "+key, true)
		a.discover(discovery, groupDiscovery, people)
		return a, w, diag
	}
	acquire := func(a *reconcileAPI, seconds int) (object, request) {
		a.t.Helper()
		a.leaseGet().reject(404)
		create, lease := a.leaseWrite("", "v1", seconds, 0, "")
		create.reply(exchange{status: 201, response: lease})
		return lease, a.leaderWatch()
	}
	stop := func(a *reconcileAPI, sig syscall.Signal) time.Time {
		a.t.Helper()
		began := time.Now()
		if err := a.cmd.Process.Signal(sig); err != nil {
			a.t.Fatal(err)
		}
		return began
	}
	guard := func(t *testing.T, diag string) {
		t.Helper()
		if c, err := net.DialTimeout("tcp", diag, 300*time.Millisecond); err == nil {
			c.Close()
			t.Fatal("diagnostics still listening when release began")
		}
	}
	for _, stage := range []string{"release", "conflict", "conflict-new-holder", "new-holder", "forbidden", "release-deadline", "handle-stop"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			flags := elected + grace + "650"
			if stage == "handle-stop" {
				flags += " --stop-after-ms=1250"
			}
			a, w, diag := cohost(t, flags)
			_, stream := acquire(a, 9)
			pending, _ := w.pendingReview(t)
			var began time.Time
			if stage == "handle-stop" {
				select {
				case <-stream.Context().Done():
					began = time.Now()
				case <-time.After(3 * time.Second):
					t.Fatal("handle stop did not cancel the controller")
				}
			} else {
				began = stop(a, syscall.SIGTERM)
				disconnected(t, stream)
			}
			checkProbe(t, diag, "GET", "/readyz", 503)
			checkDrainMetrics(t, diag, 1, 0)
			// The next renewal isn't due for four seconds. Any earlier Lease
			// request must be the release read and must wait for the timeout.
			fresh := a.leaseGet()
			started := time.Now()
			checkDelay(t, began, 570*time.Millisecond, 2*time.Second)
			w.checkClosed(t, pending)
			guard(t, diag)
			switch stage {
			case "new-holder":
				fresh.ok(existingLease("taken", "replica-b", futureTime))
			case "release-deadline":
				// The unexpired election budget is longer than the independent
				// two-second release cap. The timeout remains the original error.
				a.failed(timeout)
				disconnected(t, fresh)
				checkDelay(t, started, 1800*time.Millisecond, 3200*time.Millisecond)
				return
			default:
				fresh.ok(existingLease("current+/=", self, oldTime))
				write, ack := expectLeaseRelease(a, "current+/=", 7)
				switch stage {
				case "forbidden":
					write.reject(403)
				case "conflict", "conflict-new-holder":
					write.reject(409)
					again := a.leaseGet()
					if stage == "conflict-new-holder" {
						again.ok(existingLease("new", "replica-b", futureTime))
					} else {
						again.ok(existingLease("new", self, oldTime))
						next, ack := expectLeaseRelease(a, "new", 7)
						next.ok(ack)
					}
				default:
					write.ok(ack)
				}
			}
			a.failed(timeout)
		})
	}
	for _, stage := range []string{"renew", "lost", "interrupted-renewal"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			a, w, diag := cohost(t, electionArgs+" --lease-duration=7 --renew-deadline=5 --retry-period=1"+release+opt+grace+"1700")
			lease, stream := acquire(a, 7)
			held, _ := w.pendingReview(t)
			began := stop(a, syscall.SIGINT)
			disconnected(t, stream)
			renewal := a.leaseGet()
			checkDrainMetrics(t, diag, 1, 0)
			if stage == "lost" {
				renewal.ok(existingLease("other", "replica-b", futureTime))
				a.finish(true)
				if strings.Contains(string(a.output), timeout) {
					t.Fatal("leadership loss misreported as graceful deadline")
				}
				w.checkClosed(t, held)
				return
			}
			if stage == "renew" {
				renewal.ok(lease)
				acquired := lease["spec"].(object)["acquireTime"].(string)
				patch, next := a.leaseWrite("v1", "v2", 7, 0, acquired)
				patch.ok(next)
				checkDrainMetrics(t, diag, 1, 0)
			}
			fresh := a.leaseGet()
			checkDelay(t, began, 1610*time.Millisecond, 2800*time.Millisecond)
			disconnected(t, renewal)
			w.checkClosed(t, held)
			guard(t, diag)
			fresh.ok(existingLease("post-join", self, oldTime))
			write, ack := expectLeaseRelease(a, "post-join", 7)
			write.ok(ack)
			a.failed(timeout)
		})
	}
	t.Run("operator", func(t *testing.T) {
		t.Parallel()
		l := loopback(t)
		w := webhook{address: l.Addr().String(), config: config}
		l.Close()
		args := "dev --watch" + strings.TrimPrefix(elected, devController+" --watch") + grace + "650 --webhook-bind-address=" + w.address + " " + cert + " " + key
		a := startRuntime(t, binary, "operator", args, false)
		a.discover(discovery, greetingDiscovery, greetings)
		a.discover("/api/v1", coreDiscovery, greetings)
		a.leaseGet().reject(404)
		create, lease := a.leaseWrite("", "v1", 9, 0, "")
		create.reply(exchange{status: 201, response: lease})
		a.expect("GET", greetings, nil).ok(greetingList("roots"))
		a.expect("GET", configsPath, nil).ok(snapshot("items").response)
		streams := a.scopedWatches(map[string]watchScope{"roots": {greetings, false}, "items": {configsPath, false}})
		held, _ := w.pendingReview(t)
		began := stop(a, syscall.SIGTERM)
		fresh := a.leaseGet()
		checkDelay(t, began, 600*time.Millisecond, 2*time.Second)
		disconnected(t, streams["roots"])
		disconnected(t, streams["items"])
		w.checkClosed(t, held)
		fresh.ok(lease)
		patch, ack := expectLeaseRelease(a, "v1", 0)
		patch.ok(ack)
		a.failed(timeout)
	})
	t.Run("standby", func(t *testing.T) {
		t.Parallel()
		a, w, _ := cohost(t, elected+grace+"600")
		a.leaseGet().ok(existingLease("other", "replica-b", futureTime))
		held, _ := w.pendingReview(t)
		began := stop(a, syscall.SIGTERM)
		a.failed(timeout)
		checkDelay(t, began, 540*time.Millisecond, 2*time.Second)
		w.checkClosed(t, held)
	})
	for _, stage := range []string{"hook-expired", "hook-failure", "configmap"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			flags := elected + grace + "650 --monitor-on-stop=flush,all,v1,ConfigMap,dev,flushed"
			if stage == "configmap" {
				flags += " --leader-election-lock=configmap"
			}
			a := startRuntime(t, binary, "manager", flags, true)
			a.discover(discovery, groupDiscovery, people)
			var stream request
			if stage == "configmap" {
				a.expect("GET", configLockPath, nil).reject(404)
				create, record := a.configLockWrite("", self, 9, 0, "", nil)
				create.reply(exchange{status: 201, response: lockConfigMap("v1", record)})
				stream = a.leaderWatch()
			} else {
				_, stream = acquire(a, 9)
			}
			began := stop(a, syscall.SIGTERM)
			a.discover("/api/v1", coreDiscovery, people)
			hook := a.expect("GET", configsPath+"/flushed", nil)
			if stage == "hook-failure" {
				hook.reject(403)
				a.finish(true)
				if strings.Contains(string(a.output), timeout) {
					t.Fatal("hook failure misreported as timeout")
				}
				disconnected(t, stream)
				return
			}
			path := leasePath
			if stage == "configmap" {
				path = configLockPath
			}
			fresh := a.expect("GET", path, nil)
			checkDelay(t, began, 600*time.Millisecond, 2*time.Second)
			disconnected(t, stream)
			disconnected(t, hook)
			if stage == "configmap" {
				fresh.ok(lockConfigMap("latest", lockRecord(self)))
				write, record := a.configLockWrite("latest", "", 1, 7, "", nil)
				write.ok(lockConfigMap("released", record))
			} else {
				fresh.ok(existingLease("latest", self, oldTime))
				write, ack := expectLeaseRelease(a, "latest", 7)
				write.ok(ack)
			}
			a.failed(timeout)
		})
	}
	t.Run("normal-stop-no-deadline", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", elected, false)
		a.discover(discovery, groupDiscovery, people)
		lease, stream := acquire(a, 9)
		stop(a, syscall.SIGTERM)
		fresh := a.leaseGet()
		disconnected(t, stream)
		fresh.ok(lease)
		patch, ack := expectLeaseRelease(a, "v1", 0)
		patch.ok(ack)
		a.finish(false)
	})
	for name, flags := range map[string]string{
		"missing-cancel": electionArgs + opt + grace + "500",
		"no-election":    devController + " --watch" + opt + release,
		"duplicate":      elected + opt,
		"assigned":       electionArgs + release + opt + "=true",
		"assigned-empty": electionArgs + release + opt + "=",
		"without-watch":  strings.Replace(elected, " --watch", "", 1),
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", flags, false).finish(true) })
	}
}
