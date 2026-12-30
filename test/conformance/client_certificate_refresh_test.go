package conformance

import (
	"crypto/x509"
	"io"
	"net/http"
	"net/url"
	"os"
	"syscall"
	"testing"
	"time"
)

// Hold a worker and a watch concurrently. A certificate change should open
// a new WATCH at the last complete cursor, leaving the outstanding mutation
// untouched, even when both streams share an HTTP/2 transport.
func TestClientCertificateRefresh(t *testing.T) {
	f := newRotationCases(t)
	const (
		reload    = " --reload-client-certificate"
		interval  = " --client-certificate-refresh-ms="
		refresh   = reload + interval + "80"
		discovery = "/apis/lab.example/v1"
		cursor    = "observed+/="
		get       = "client get " + personArgs + " --name=kai"
	)
	setup := func(t *testing.T, a *rotationFixture) {
		t.Helper()
		d := a.expect("GET", discovery, nil)
		checkClientIdentity(t, d, f.first)
		io.WriteString(d.ResponseWriter, groupDiscovery)
		close(d.done)
	}
	watch := func(t *testing.T, a *rotationFixture) request {
		t.Helper()
		setup(t, a)
		page := a.page("")
		checkClientIdentity(t, page, f.first)
		page.ok(personList("initial"))
		w := a.watch("initial")
		checkClientIdentity(t, w, f.first)
		w.ResponseWriter.(http.Flusher).Flush()
		return w
	}
	quiet := func(t *testing.T, a *rotationFixture, r request, d time.Duration) {
		t.Helper()
		select {
		case <-a.exited:
			t.Fatalf("unexpected exit: %s", a.output)
		case call := <-a.requests:
			t.Fatalf("unexpected %s %s", call.Method, call.URL)
		case <-r.Context().Done():
			t.Fatalf("aborted %s %s", r.Method, r.URL)
		case <-time.After(d):
		}
	}
	bookmark := func(w request, rv string) {
		w.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"resourceVersion": rv}})
	}
	changed := personObject("other", "20", object{"message": "second"}, nil)
	for _, proto := range []string{"http1", "http2"} {
		protocol := ""
		if proto == "http2" {
			protocol = " --http2"
		}
		for _, kind := range []string{"live", "shared"} {
			t.Run(proto+"-"+kind, func(t *testing.T) {
				t.Parallel()
				flags, credentials := " --watch", "direct"
				expectedGets := float64(6)
				if kind == "shared" {
					flags, credentials = sharedFlags, "cfg-list"
					expectedGets = 4
				}
				l := loopback(t)
				addr := l.Addr().String()
				l.Close()
				a := f.start(t, "manager "+devController+flags+refresh+protocol+" --log-watch-errors "+metricsFlag+addr, credentials)
				w := watch(t, a)
				p := repairTarget("dev")
				w.sendEvent("ADDED", p)
				if kind == "live" {
					read := a.get("kai")
					checkClientIdentity(t, read, f.first)
					read.ok(p)
				}
				held := a.patch("kai", "2", object{key: privateMessage})
				checkClientIdentity(t, held, f.first)
				bookmark(w, cursor)
				// An incomplete next event can neither advance the cursor nor
				// cause a decode error during an intentional reconnect.
				io.WriteString(w.ResponseWriter, `{"type":"ADDED","object":{"metadata":{"resourceVersion":"partial"},`)
				w.ResponseWriter.(http.Flusher).Flush()
				quiet(t, a, held, 120*time.Millisecond)
				if a.config != "" {
					if err := os.Remove(a.config); err != nil {
						t.Fatal(err)
					}
				}
				a.publish(t, f.renewed)
				resumed := a.watch(cursor)
				checkClientIdentity(t, resumed, f.renewed)
				disconnected(t, w)
				resumed.ResponseWriter.(http.Flusher).Flush()
				quiet(t, a, held, 200*time.Millisecond)
				held.ok(p)
				resumed.sendEvent("ADDED", changed)
				if kind == "live" {
					read := a.get("other")
					checkClientIdentity(t, read, f.renewed)
					read.ok(changed)
				}
				write := a.patch("other", "20", object{key: "second"})
				checkClientIdentity(t, write, f.renewed)
				write.ok(changed)
				checkRESTCounts(t, addr, restCounts{{"200", write.Host, "GET"}: expectedGets, {"200", write.Host, "PATCH"}: 2})
				stopManager(a.reconcileAPI, syscall.SIGTERM, resumed)
				if len(a.output) > 0 {
					t.Fatal("intentional certificate rotation emitted a watch error")
				}
			})
		}
		t.Run(proto+"-worker-only", func(t *testing.T) {
			t.Parallel()
			a := f.start(t, "manager "+devController+refresh+protocol, "direct")
			setup(t, a)
			p := repairTarget("dev")
			a.page("").ok(personList("root", p, changed))
			read := a.get("kai")
			checkClientIdentity(t, read, f.first)
			read.ok(p)
			held := a.patch("kai", "2", object{key: privateMessage})
			checkClientIdentity(t, held, f.first)
			a.publish(t, f.renewed)
			quiet(t, a, held, 220*time.Millisecond)
			held.ok(p)
			next := a.get("other")
			checkClientIdentity(t, next, f.renewed)
			next.ok(changed)
			write := a.patch("other", "20", object{key: "second"})
			checkClientIdentity(t, write, f.renewed)
			write.ok(changed)
			a.finish(false)
		})
	}
	t.Run("pending-response-headers", func(t *testing.T) {
		t.Parallel()
		a := f.start(t, "manager "+devController+" --watch --log-watch-errors"+refresh, "direct")
		setup(t, a)
		a.page("").ok(personList("held"))
		first := a.watch("held")
		checkClientIdentity(t, first, f.first)
		// The server accepted this stream but hasn't sent any headers yet.
		a.publish(t, f.renewed)
		next := a.watch("held")
		checkClientIdentity(t, next, f.renewed)
		disconnected(t, first)
		next.sendEvent("ADDED", changed)
		read := a.get("other")
		checkClientIdentity(t, read, f.renewed)
		stopManager(a.reconcileAPI, syscall.SIGTERM, next, read)
		if len(a.output) > 0 {
			t.Fatal("rotation before response headers emitted a watch error")
		}
	})
	t.Run("watch-list-before-boundary", func(t *testing.T) {
		t.Parallel()
		a := f.start(t, "manager "+devController+sharedFlags+" --watch-list --http2 --log-watch-errors"+refresh, "cfg-files")
		setup(t, a)
		q := url.Values{
			"watch": {"true"}, "allowWatchBookmarks": {"true"}, "sendInitialEvents": {"true"},
			"resourceVersionMatch": {"NotOlderThan"}, "labelSelector": {label + "=true"},
		}
		first := a.expect("GET", people, q)
		checkClientIdentity(t, first, f.first)
		first.sendEvent("ADDED", repairTarget("dev"))
		quiet(t, a, first, 120*time.Millisecond)
		a.publish(t, f.renewed)
		// A partial initial snapshot has no safe continuation cursor.
		// Start a new streaming LIST and discard the old, unpublished row.
		next := a.expect("GET", people, q)
		checkClientIdentity(t, next, f.renewed)
		disconnected(t, first)
		next.sendEvent("ADDED", changed)
		next.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person",
			"metadata": object{"resourceVersion": "21", "annotations": object{"k8s.io/initial-events-end": "true"}}})
		write := a.patch("other", "20", object{key: "second"})
		checkClientIdentity(t, write, f.renewed)
		write.ok(changed)
		quiet(t, a, next, 160*time.Millisecond)
		stopManager(a.reconcileAPI, syscall.SIGTERM, next)
		if len(a.output) > 0 {
			t.Fatal("rotation during initial watch-list emitted a watch error")
		}
	})
	t.Run("keep-working-watch", func(t *testing.T) {
		t.Parallel()
		a := f.start(t, "manager "+devController+sharedFlags+refresh+" --log-watch-errors", "direct")
		w := watch(t, a)
		sockets := a.connections.Load()
		// Even an otherwise valid cert must have the original subject.
		replacements := []testIdentity{
			f.first,
			{chain: f.renewed.chain},
			{chain: []byte(fixtureSecret), key: f.renewed.key},
			{chain: f.renewed.chain, key: f.first.key},
			f.issue(func(c *x509.Certificate) { c.Subject.Organization = []string{"other-group"} }),
		}
		for _, id := range replacements {
			a.publish(t, id)
			quiet(t, a, w, 180*time.Millisecond)
			if a.connections.Load() != sockets {
				t.Fatal("unchanged or unusable replacement triggered a handshake")
			}
		}
		bookmark(w, cursor)
		quiet(t, a, w, 100*time.Millisecond)
		a.publish(t, f.renewed)
		next := a.watch(cursor)
		checkClientIdentity(t, next, f.renewed)
		disconnected(t, w)
		stopManager(a.reconcileAPI, syscall.SIGTERM, next)
		if len(a.output) > 0 {
			t.Fatal("replacement attempts emitted a watch error")
		}
	})
	t.Run("generic-watch-is-one-stream", func(t *testing.T) {
		t.Parallel()
		a := f.start(t, "client watch "+personArgs+refresh, "direct")
		setup(t, a)
		w := a.expect("GET", people, url.Values{"watch": {"true"}})
		checkClientIdentity(t, w, f.first)
		w.ResponseWriter.(http.Flusher).Flush()
		a.publish(t, f.renewed)
		quiet(t, a, w, 230*time.Millisecond)
		io.WriteString(w.ResponseWriter, added+"\n")
		close(w.done)
		a.finish(false)
		checkClientJSON(t, a.output, added)
	})
	for _, ms := range []string{"50", "3600000"} {
		t.Run("valid-"+ms, func(t *testing.T) {
			a := f.start(t, get+interval+ms+reload, "cfg-files")
			setup(t, a)
			read := a.get("kai")
			checkClientIdentity(t, read, f.first)
			read.ok(ownerRoot("kai"))
			a.finish(false)
		})
	}
	for name, value := range map[string]string{
		"without-reload": interval + "80",
		"duplicate":      refresh + interval + "80",
		"missing":        reload + " --client-certificate-refresh-ms",
		"empty":          reload + interval, "zero": reload + interval + "0", "short": reload + interval + "49",
		"too-long": reload + interval + "3600001", "overflow": reload + interval + "18446744073709551616",
		"negative": reload + interval + "-100", "positive-sign": reload + interval + "+80",
		"units": reload + interval + "80ms", "fraction": reload + interval + "80.0",
		"cfg-data": refresh, "cfg-token": refresh, "token": refresh, "no-files": refresh,
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			a := f.start(t, get+value, name)
			a.finish(true)
			if a.connections.Load() != 0 {
				t.Fatal("invalid options contacted the API")
			}
		})
	}
}
