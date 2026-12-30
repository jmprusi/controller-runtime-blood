package conformance

import (
	"io"
	"net/http"
	"syscall"
	"testing"
	"time"
)

func TestWatchRecovery(t *testing.T) {
	binary := clientBinary(t)
	const discovery = "/apis/lab.example/v1"
	start := func(t *testing.T, shared bool) (*reconcileAPI, request) {
		t.Helper()
		// Watch failures have their own budget, independent of work queue retries.
		command, args := "reconcile", personArgs+" --watch --cache"
		if shared {
			command, args = "manager", devController+sharedFlags
		}
		a := startRuntime(t, binary, command, args+" --max-attempts=1", false)
		a.discover(discovery, groupDiscovery, people)
		page := a.page("")
		page.ResponseWriter.Header().Set("Connection", "close")
		page.ok(personList("1"))
		return a, a.watch("1")
	}
	bookmark := func(r request, rv string) {
		r.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"resourceVersion": rv}})
	}
	temporary := func(code, after int) object {
		s := exchange{}.reject(code).response
		if after > 0 {
			s["details"] = object{"retryAfterSeconds": after}
		}
		return s
	}
	for name, shared := range map[string]bool{"independent": false, "shared": true} {
		t.Run(name+"-truncated-json", func(t *testing.T) {
			t.Parallel()
			a, first := start(t, shared)
			first.reject(503)
			stream := a.watch("1")
			// Only the complete bookmark may advance the cursor and reset the
			// budget. Each partial frame consumes one attempt, even on HTTP 200.
			bookmark(stream, "committed+/=")
			for attempt := 1; attempt <= 3; attempt++ {
				begin := time.Now()
				io.WriteString(stream.ResponseWriter, `{"type":"ADDED","object":{"metadata":{"resourceVersion":"partial"},`)
				close(stream.done)
				if attempt < 3 {
					stream = a.watch("committed+/=")
					checkDelay(t, begin, time.Duration(100*attempt-25)*time.Millisecond, time.Second)
				}
			}
			a.finish(true)
		})
		t.Run(name+"-exhausted", func(t *testing.T) {
			t.Parallel()
			a, r := start(t, shared)
			begin := time.Now()
			r.reject(503)
			next := a.watch("1")
			checkDelay(t, begin, 80*time.Millisecond, time.Second)
			bookmark(next, "1") // no forward progress
			begin = time.Now()
			next.sendEvent("ERROR", temporary(429, 0))
			close(next.done)
			last := a.watch("1")
			checkDelay(t, begin, 175*time.Millisecond, time.Second)
			last.reject(503)
			a.failed("503")
		})
		t.Run(name+"-bookmark-and-relist", func(t *testing.T) {
			t.Parallel()
			a, r := start(t, shared)
			r.reject(503)
			a.watch("1").reject(429)
			next := a.watch("1")
			bookmark(next, "b+/=")
			next.sendEvent("ERROR", temporary(503, 0))
			close(next.done)
			a.watch("b+/=").reject(503)
			a.watch("b+/=").reject(410)
			a.page("").ok(personList("fresh"))
			a.watch("fresh").reject(503)
			a.watch("fresh").reject(503)
			last := a.watch("fresh")
			last.sendEvent("ADDED", personObject("kai", "9", object{"message": "restored"}, nil))
			a.patch("kai", "9", object{key: "restored"}).ok(ownerRoot("kai"))
			last.sendEvent("ERROR", exchange{}.reject(403).response)
			close(last.done)
			a.failed("403")
		})
	}
	t.Run("clean-eof-retains-budget", func(t *testing.T) {
		t.Parallel()
		a, r := start(t, false)
		r.reject(503)
		close(a.watch("1").done)
		a.watch("1").reject(503)
		a.watch("1").reject(429)
		a.failed("429")
	})
	t.Run("connection-lost", func(t *testing.T) {
		t.Parallel()
		a, r := start(t, false)
		// A fresh TCP connection closes before an HTTP response. Distinct
		// from a clean HTTP EOF, this consumes a watch failure.
		conn, _, err := r.ResponseWriter.(http.Hijacker).Hijack()
		if err != nil {
			t.Fatal(err)
		}
		begin := time.Now()
		conn.Close()
		close(r.done)
		next := a.watch("1")
		checkDelay(t, begin, 80*time.Millisecond, time.Second)
		next.reject(503)
		a.watch("1").reject(503)
		a.failed("503")
	})
	t.Run("http-delay-floor", func(t *testing.T) {
		t.Parallel()
		a, r := start(t, false)
		r.ResponseWriter.Header().Set("Retry-After", "2")
		begin := time.Now()
		r.reply(exchange{status: 429, response: temporary(429, 1)})
		next := a.watch("1")
		checkDelay(t, begin, 1950*time.Millisecond, 3500*time.Millisecond)
		next.reject(403)
		a.failed("403")
	})
	t.Run("queued-retry-before-resume", func(t *testing.T) {
		t.Parallel()
		a := startReconcile(t, binary, personArgs+" --watch --cache --retry-base-ms=50", true)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("1"))
		stream := a.watch("1")
		stream.sendEvent("ADDED", personObject("kai", "2", object{"message": "initial"}, nil))
		held := a.patch("kai", "2", object{key: "initial"})
		begin := time.Now()
		stream.sendEvent("ERROR", temporary(429, 1))
		close(stream.done)
		held.reject(409)
		live := personObject("kai", "3", object{"message": "fresh"}, nil)
		a.get("kai").ok(live)
		a.patch("kai", "3", object{key: "fresh"}).ok(live)
		checkDelay(t, begin, 25*time.Millisecond, 800*time.Millisecond)
		next := a.watch("2")
		checkDelay(t, begin, 950*time.Millisecond, 2500*time.Millisecond)
		next.reject(403)
		a.failed("403")
	})
	t.Run("dynamic-source-resume", func(t *testing.T) {
		t.Parallel()
		a, roots, stream := loadedDynamic(t, binary, "site")
		stream.sendEvent("ERROR", temporary(503, 0))
		close(stream.done)
		next := a.scopedWatches(map[string]watchScope{"first": {configsPath, false}})["first"]
		next.sendEvent("MODIFIED", dynamicConfig("site", "4", "updated"))
		live := indexedPerson("kai", "5", "site")
		a.get("kai").ok(live)
		a.patch("kai", "5", object{key: "updated"}).ok(live)
		stopManager(a, syscall.SIGTERM, roots, next)
	})
	t.Run("cancel-shared-retry", func(t *testing.T) {
		t.Parallel()
		a, r := start(t, true)
		r.ResponseWriter.Header().Set("Retry-After", "30")
		r.reject(429)
		select {
		case call := <-a.requests:
			t.Fatalf("ignored Retry-After: %s", call.URL)
		case <-a.exited:
			t.Fatalf("watch was not retried: %s", a.output)
		case <-time.After(150 * time.Millisecond):
		}
		stopManager(a, syscall.SIGTERM)
	})
	for name, code := range map[string]int{"conflict": 409, "forbidden": 403} {
		t.Run("terminal-"+name, func(t *testing.T) {
			a, r := start(t, false)
			r.reject(code)
			a.finish(true)
		})
	}
	t.Run("terminal-malformed", func(t *testing.T) {
		a, r := start(t, true)
		r.sendEvent("ADDED", object{"apiVersion": personVersion, "kind": "Person"})
		close(r.done)
		a.finish(true)
	})
	for _, stage := range []string{"discovery", "list"} {
		t.Run("terminal-"+stage, func(t *testing.T) {
			a := startReconcile(t, binary, personArgs+" --watch", false)
			if stage == "discovery" {
				a.expect("GET", discovery, nil).reject(503)
			} else {
				a.discover(discovery, groupDiscovery, people)
				a.page("").reject(403)
			}
			a.finish(true)
		})
	}
}
