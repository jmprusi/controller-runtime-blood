package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// Each handler stays open until the test replies. This lets a test hold a
// worker on a GET and send watch events while the key is still in flight.
type request struct {
	http.ResponseWriter
	*http.Request
	done chan struct{}
}

func (r request) reply(e exchange) {
	r.WriteHeader(e.status)
	json.NewEncoder(r.ResponseWriter).Encode(e.response)
	close(r.done)
}

func (r request) emit(name, version string) {
	json.NewEncoder(r.ResponseWriter).Encode(event("MODIFIED", configMap(name, version, nil, nil)))
	r.ResponseWriter.(http.Flusher).Flush()
}

type queueAPI struct {
	t        *testing.T
	requests chan request
	exited   chan struct{}
	output   []byte
	cmd      *exec.Cmd
}

func startQueue(t *testing.T, binary string, flags ...string) *queueAPI {
	return startScripted(t, binary, func(srv *httptest.Server) []string {
		srv.Start()
		return append([]string{strings.TrimPrefix(srv.URL, "http://127.0.0.1:"), "sample"}, flags...)
	})
}

func startScripted(t *testing.T, binary string, start func(*httptest.Server) []string) *queueAPI {
	return startScriptedEnv(t, binary, func(s *httptest.Server) ([]string, []string) { return start(s), nil })
}

func startScriptedEnv(t *testing.T, binary string, start func(*httptest.Server) ([]string, []string)) *queueAPI {
	return startScriptedTimeout(t, binary, 15*time.Second, start)
}

func startScriptedTimeout(t *testing.T, binary string, timeout time.Duration, start func(*httptest.Server) ([]string, []string)) *queueAPI {
	return startScriptedOutput(t, binary, timeout, nil, nil, start)
}

// Capture combined output by default. Log fixtures can redirect stdout
// independently or hold stderr open without consuming it.
func startScriptedOutput(t *testing.T, binary string, timeout time.Duration, stdout, stderr io.Writer, start func(*httptest.Server) ([]string, []string)) *queueAPI {
	q := &queueAPI{t: t, requests: make(chan request), exited: make(chan struct{})}
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	// Only release outstanding handlers when the test stops writing to them.
	// The command's own timeout or disconnection may happen sooner.
	stop := make(chan struct{})
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		call := request{w, r, make(chan struct{})}
		select {
		case q.requests <- call:
			select {
			case <-call.done:
			case <-stop:
			}
		case <-stop:
		}
	}))
	args, env := start(srv)
	q.cmd = exec.CommandContext(ctx, binary, args...)
	q.cmd.Env = env
	q.cmd.WaitDelay = time.Second
	// Publish the process before any fixture can signal it.
	var output bytes.Buffer
	q.cmd.Stdout, q.cmd.Stderr = &output, &output
	if stdout != nil {
		q.cmd.Stdout = stdout
	}
	if stderr != nil {
		q.cmd.Stderr = stderr
	}
	if err := q.cmd.Start(); err != nil {
		cancel()
		srv.Close()
		t.Fatal(err)
	}
	go func() {
		_ = q.cmd.Wait()
		q.output = output.Bytes()
		close(q.exited)
	}()
	t.Cleanup(func() {
		cancel()
		close(stop)
		srv.Close()
		<-q.exited
	})
	return q
}

func (q *queueAPI) receive(method, path string) request {
	q.t.Helper()
	select {
	case r := <-q.requests:
		return r
	case <-q.exited:
		q.t.Fatalf("exited before %s %s: %s", method, path, q.output)
	case <-time.After(4 * time.Second):
		q.t.Fatalf("timeout awaiting %s %s", method, path)
	}
	return request{}
}

func (q *queueAPI) next(e exchange) request {
	q.t.Helper()
	r := q.receive(e.method, e.path)
	if r.Method != e.method || r.URL.Path != e.path {
		q.t.Fatalf("got %s %s, expected %s %s", r.Method, r.URL, e.method, e.path)
	}
	if e.path == base {
		if r.URL.Query().Get("labelSelector") != label+"=true" {
			q.t.Fatalf("wrong selector %v", r.URL)
		}
		if e.stream != nil {
			e.stream.checkQuery(q.t, r.Request)
		} else if r.URL.Query().Has("watch") {
			q.t.Fatalf("unexpected watch %s", r.URL)
		}
	}
	if e.patch != nil {
		checkPatch(q.t, r.Request, e.patch)
	}
	return r
}

func (q *queueAPI) respond(e exchange) {
	q.t.Helper()
	q.next(e).reply(e)
}

func (q *queueAPI) finish(failure bool) {
	q.t.Helper()
	select {
	case r := <-q.requests:
		q.t.Fatalf("unexpected %s %s", r.Method, r.URL)
	case <-q.exited:
		state := q.cmd.ProcessState
		if state == nil || !state.Exited() || state.Success() == failure {
			q.t.Fatalf("expected failure=%t, got %v: %s", failure, state, q.output)
		}
	case <-time.After(4 * time.Second):
		q.t.Fatal("controller failed to exit promptly")
	}
}

func testQueue(t *testing.T, binary string) {
	a := configMap("a", "1", nil, nil)
	b := configMap("b", "2", nil, nil)
	c := configMap("c", "3", nil, nil)
	for _, flags := range [][]string{{"--workers=0"}, {"--workers=33"}, {"--workers=bad"}, {"--workers=1", "--workers=2"}, {"--watch", "--watch"}} {
		t.Run(strings.Join(flags, "-"), func(t *testing.T) { runArgs(t, binary, flags, true) })
	}
	t.Run("list-dedup", func(t *testing.T) {
		runArgs(t, binary, []string{"--workers=32"}, false, list(a, a, a), read("a", a))
	})
	t.Run("retry-after", func(t *testing.T) {
		q := startQueue(t, binary, "--workers=1")
		q.respond(list(a, b))
		first := q.next(read("a", a))
		first.ResponseWriter.Header().Set("Retry-After", "1")
		start := time.Now()
		first.reply(read("a", a).reject(429))
		other := q.next(read("b", b))
		if elapsed := time.Since(start); elapsed >= time.Second {
			t.Errorf("unrelated key blocked for %s by Retry-After", elapsed)
		}
		other.reply(read("b", b))
		retry := q.next(read("a", a))
		if elapsed := time.Since(start); elapsed < 980*time.Millisecond {
			t.Errorf("retry after %s, expected Retry-After floor of 1s", elapsed)
		}
		retry.reply(read("a", a))
		q.finish(false)
	})
	t.Run("list-drain-and-retry", func(t *testing.T) {
		q := startQueue(t, binary)
		q.respond(snapshot("4", a, b, a, b))
		first := q.next(read("a", a))
		start := time.Now()
		first.reply(read("a", a).reject(429))
		q.respond(read("b", b)) // No sleeping the sole worker during backoff.
		second := q.next(read("a", a))
		if elapsed := time.Since(start); elapsed < 85*time.Millisecond {
			t.Errorf("first retry after %s, want 100ms backoff", elapsed)
		}
		second.reply(read("a", configMap("a", "5", "stale", nil)))
		write := q.next(patch("a", "5", "stale"))
		start = time.Now()
		write.reply(patch("a", "5", "stale").reject(503))
		third := q.next(read("a", a))
		if elapsed := time.Since(start); elapsed < 175*time.Millisecond {
			t.Errorf("second retry after %s, want 200ms backoff", elapsed)
		}
		third.reply(read("a", configMap("a", "6", "new", "new")))
		q.finish(false)
	})
	t.Run("delayed-duplicates-and-reset", func(t *testing.T) {
		q := startQueue(t, binary, "--workers=1", "--watch")
		q.respond(snapshot("4"))
		stream := q.next(watch("4"))
		stream.emit("a", "5")
		first := q.next(read("a", a))
		first.ResponseWriter.Header().Set("Retry-After", "1")
		start := time.Now()
		first.reply(read("a", a).reject(429))

		// With one worker, B starting proves A has finished its failed attempt.
		// C starting proves both duplicate events were consumed during cooldown.
		stream.emit("b", "6")
		q.respond(read("b", b))
		stream.emit("a", "7")
		stream.emit("a", "8")
		stream.emit("c", "9")
		q.respond(read("c", c))
		retry := q.next(read("a", a))
		if elapsed := time.Since(start); elapsed < 980*time.Millisecond {
			t.Errorf("duplicate bypassed Retry-After after %s", elapsed)
		}
		retry.reply(read("a", a))

		// A fresh event after success gets the full three-attempt budget again.
		stream.emit("b", "10")
		q.respond(read("b", b))
		stream.emit("a", "11")
		close(stream.done)
		q.respond(read("a", a).reject(409))
		q.respond(read("a", a).reject(503))
		q.respond(read("a", a))
		q.respond(watch("11").reject(403))
		q.finish(true)
	})
	t.Run("workers-and-dirty-keys", func(t *testing.T) {
		q := startQueue(t, binary, "--watch", "--workers=2")
		q.respond(snapshot("4", a, a))
		q.respond(read("a", a))
		stream := q.next(watch("4"))
		stream.emit("a", "5")
		held := q.next(read("a", a))
		stream.emit("a", "6")
		stream.emit("a", "7")
		stream.emit("b", "8")
		other := q.next(read("b", b)) // Must overlap A, never another A.
		stream.emit("c", "9")
		stream.emit("c", "10")
		close(stream.done)
		// Two occupied workers. Neither a third GET nor an early reconnect is allowed.
		select {
		case r := <-q.requests:
			t.Fatalf("request while both workers busy: %s", r.URL)
		case <-time.After(200 * time.Millisecond):
		}
		other.reply(read("b", b))
		q.respond(read("c", c))
		held.reply(read("a", a))
		q.respond(read("a", a)) // Exactly one follow-up despite two changes.
		q.respond(watch("10").reject(403))
		q.finish(true)
	})
	t.Run("cancel-held-worker", func(t *testing.T) {
		q := startQueue(t, binary, "--watch", "--workers=2")
		q.respond(snapshot("4"))
		stream := q.next(watch("4"))
		stream.emit("a", "5")
		q.next(read("a", a)) // Leave this GET unanswered until fixture cleanup.
		stream.emit("b", "6")
		q.respond(read("b", b).reject(403))
		q.finish(true)
	})
	for _, code := range []int{403, 503} {
		t.Run(fmt.Sprintf("quiet-watch-%d", code), func(t *testing.T) {
			q := startQueue(t, binary, "--workers=1", "--watch")
			q.respond(snapshot("4"))
			stream := q.next(watch("4"))
			stream.emit("a", "5")
			q.respond(read("a", a).reject(code))
			if code == 503 {
				q.respond(read("a", a).reject(code))
				q.respond(read("a", a).reject(code))
			}
			q.finish(true) // The stream is still open, so a failed worker must wake the watch.
		})
	}
}
