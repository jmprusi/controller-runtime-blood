package conformance

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestWebhookAdmissionLogs(t *testing.T) {
	binary := clientBinary(t)
	const (
		flag      = "--log-admission"
		discovery = "/apis/lab.example/v1"
		private   = privateLogValue
	)
	start := func(t *testing.T, mode string, stderr io.Writer, options ...string) (*reconcileAPI, webhook) {
		t.Helper()
		cfg, cert, key := webhookCert(t)
		slot := loopback(t)
		w := webhook{slot.Addr().String(), cfg, &http.Client{
			Transport:     &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Timeout:       3 * time.Second,
		}}
		slot.Close()
		var stdout bytes.Buffer
		q := startScriptedOutput(t, binary, 20*time.Second, &stdout, stderr, func(s *httptest.Server) ([]string, []string) {
			s.Start()
			args := []string{mode, w.address, cert, key}
			if mode != "webhook" {
				target := devController
				if mode == "operator" {
					target = "dev"
				}
				args = []string{mode, strings.TrimPrefix(s.URL, "http://127.0.0.1:"), target, "--watch", "--webhook-bind-address=" + w.address, cert, key}
			}
			return append(args, options...), nil
		})
		t.Cleanup(func() {
			select {
			case <-q.exited:
				if stdout.Len() > 0 {
					t.Error("unexpected webhook stdout")
				}
				if bytes.Contains(q.output, []byte(private)) {
					t.Error("sensitive admission context in logs")
				}
			default:
			}
		})
		return &reconcileAPI{queueAPI: q}, w
	}
	ready := func(t *testing.T, a *reconcileAPI, w webhook) {
		t.Helper()
		until := time.Now().Add(4 * time.Second)
		for {
			resp, err := w.client.Get("https://" + w.address + "/healthz")
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode != 200 {
					t.Fatalf("healthz: %d", resp.StatusCode)
				}
				return
			}
			if time.Now().After(until) {
				t.Fatal(err)
			}
			select {
			case <-a.exited:
				t.Fatal("webhook stopped at startup")
			case <-time.After(15 * time.Millisecond):
			}
		}
	}
	validID := regexp.MustCompile(`^a-[1-9][0-9]*$`)
	type decision struct {
		operation, uid   string
		allowed, patched bool
	}
	lines := func(a *reconcileAPI) []object {
		t := a.t
		t.Helper()
		if len(a.output) == 0 || a.output[len(a.output)-1] != '\n' {
			t.Fatal("expected newline-terminated JSON logs")
		}
		var out []object
		for line := range bytes.SplitSeq(a.output[:len(a.output)-1], []byte{'\n'}) {
			var event object
			if err := json.Unmarshal(line, &event); err != nil {
				t.Fatalf("invalid JSON log: %v", err)
			}
			out = append(out, event)
		}
		return out
	}
	verify := func(t *testing.T, events []object, want ...decision) {
		t.Helper()
		if len(events) != len(want) {
			t.Fatalf("got %d admission entries, want %d", len(events), len(want))
		}
		seen := map[string]bool{}
		for i, record := range events {
			id, _ := record["admissionID"].(string)
			if seen[id] || !validID.MatchString(id) {
				t.Fatal("invalid or reused admission ID")
			}
			seen[id] = true
			expected := object{"event": "admission", "admissionID": id, "apiVersion": personVersion, "kind": "Greeting", "uid": want[i].uid, "operation": want[i].operation, "allowed": want[i].allowed, "patched": want[i].patched}
			checkClientJSON(t, webhookJSON(t, record), string(webhookJSON(t, expected)))
		}
	}
	const (
		canonical = "a23f57c4-511b-4bb3-9bc5-230104dd2090"
		upper     = "9FBB9CC8-AB90-CADE-8490-92001C789AAA"
	)
	t.Run("decisions-only", func(t *testing.T) {
		a, w := start(t, "webhook", nil, flag)
		ready(t, a, w)
		// Correlation IDs are unique even for repeated AdmissionReview UIDs.
		// Never copy untrusted strings into logs or affect the echoed wire UID.
		var want []decision
		for _, tc := range []struct {
			path, operation, uid   string
			message                any
			keep, allowed, patched bool
		}{
			{validatePath, "CREATE", canonical, private, true, true, false},
			{mutatePath, "CREATE", canonical, nil, true, true, true},
			{validatePath, "UPDATE", upper, " ", true, false, false},
			{auditPath, "UPDATE", private + "\n{\"event\":\"failure\"}", " ", false, false, false},
			{auditPath, "CREATE", canonical + "0", private, false, true, false},
			{validatePath, "DELETE", "g" + canonical[1:], nil, false, true, false},
			{mutatePath, "CREATE", strings.Replace(canonical, "-", "_", 1), false, false, false, false},
			{mutatePath, "UPDATE", " " + canonical, private, false, true, false},
		} {
			p := greeting(private, "1", tc.message)
			review := admissionRequest(tc.operation, p)
			review["uid"], review["name"], review["namespace"] = tc.uid, private, private
			review["userInfo"] = object{"username": private, "groups": []string{private}, "extra": object{"scope": []string{private}}}
			review["options"] = object{"fieldManager": private}
			if tc.operation == "DELETE" {
				delete(review, "object")
			}
			body := webhookJSON(t, reviewEnvelope(tc.path, review))
			req, err := http.NewRequestWithContext(t.Context(), "POST", "https://"+w.address+tc.path+"?id="+private, bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Audit-ID", private)
			req.Header.Set("Authorization", "Bearer "+private)
			res, err := w.client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := io.ReadAll(io.LimitReader(res.Body, 65536))
			res.Body.Close()
			if err != nil || res.StatusCode != 200 {
				t.Fatalf("admission returned %d: %v", res.StatusCode, err)
			}
			reply := webhookResponse(t, tc.path, review, raw)
			if reply["allowed"] != tc.allowed || (reply["patch"] != nil) != tc.patched {
				t.Fatalf("unexpected decision on %s", tc.path)
			}
			uid := ""
			if tc.keep {
				uid = tc.uid
			}
			want = append(want, decision{tc.operation, uid, tc.allowed, tc.patched})
		}
		stopManager(a, syscall.SIGTERM)
		verify(t, lines(a), want...)
	})
	t.Run("invalid-envelopes", func(t *testing.T) {
		a, w := start(t, "webhook", nil, flag)
		ready(t, a, w)
		invalid := admissionRequest("CREATE", greeting("kai", "1", private))
		invalid["uid"] = canonical
		invalid["dryRun"] = private
		w.send(t, "POST", validatePath, "application/json", webhookJSON(t, reviewEnvelope(validatePath, invalid)), "", 400)
		w.send(t, "POST", mutatePath, "application/json", []byte("{"), "", 400)
		w.send(t, "POST", auditPath, "text/plain", []byte(private), "", 415)
		w.send(t, "GET", validatePath, "", nil, "", 405)
		slow := w.partial(t)
		defer slow.Close()
		stopManager(a, syscall.SIGTERM)
		w.checkClosed(t, slow)
		if len(a.output) != 0 {
			t.Fatal("logged failed transport or invalid admission")
		}
	})
	t.Run("operator-during-discovery", func(t *testing.T) {
		a, w := start(t, "operator", nil, flag)
		first := a.expect("GET", discovery, nil)
		req := admissionRequest("CREATE", greeting("kai", "1", private))
		req["uid"] = canonical
		w.review(t, validatePath, req)
		stopManager(a, syscall.SIGTERM, first)
		verify(t, lines(a), decision{"CREATE", canonical, true, false})
	})
	t.Run("manager-mixed-logs", func(t *testing.T) {
		a, w := start(t, "manager", nil, flag, "--log-reconciles", "--log-watch-errors", "--log-field=pool=tasks", "--cache")
		a.discover(discovery, groupDiscovery, people)
		stream := a.leaderWatch()
		p := personObject("kai", "1", object{"message": private}, nil)
		stream.sendEvent("ADDED", p)
		held := a.patch("kai", "1", object{key: private})
		review := admissionRequest("UPDATE", greeting("kai", "1", private))
		review["uid"] = upper
		w.review(t, validatePath, review)
		held.ok(p)
		stream.sendEvent("ERROR", exchange{}.reject(429).response)
		close(stream.done)
		next := a.watch("1")
		stopManager(a, syscall.SIGTERM, next)
		var reviews []object
		var started string
		var finish, watch bool
		for _, e := range lines(a) {
			switch e["event"] {
			case "start":
				if started != "" {
					t.Fatal("duplicate start")
				}
				started, _ = e["reconcileID"].(string)
				if started == "" {
					t.Fatal("missing reconcile ID")
				}
			case "admission":
				reviews = append(reviews, e)
			case "finish":
				if finish || e["reconcileID"] != started || e["result"] != "success" {
					t.Fatal("incorrect reconcile finish")
				}
				finish = true
			case "watch-error":
				if watch || e["action"] != "retry" || e["code"] != float64(429) {
					t.Fatal("incorrect watch report")
				}
				watch = true
			default:
				t.Fatal("unexpected log kind")
			}
		}
		if !finish || !watch {
			t.Fatal("missing watch or reconcile logs")
		}
		verify(t, reviews, decision{"UPDATE", upper, true, false})
	})
	t.Run("fatal", func(t *testing.T) {
		a, _ := start(t, "manager", nil, flag)
		a.expect("GET", discovery, nil).reply(exchange{status: 403, response: object{"apiVersion": "v1", "kind": "Status", "status": "Failure", "code": 403, "message": private}})
		a.finish(true)
		checkClientJSON(t, a.output, `{"event":"failure"}`)
	})
	for name, options := range map[string][]string{
		"duplicate": {flag, flag}, "assigned": {flag + "=true"}, "field-only": {flag, "--log-field=pool=private"},
	} {
		t.Run("reject-"+name, func(t *testing.T) { a, _ := start(t, "webhook", nil, options...); a.finish(true) })
	}
	for _, mode := range []string{"manager", "operator"} {
		t.Run("reject-no-webhook-"+mode, func(t *testing.T) {
			target := devController
			if mode == "operator" {
				target = "dev"
			}
			startLogged(t, binary, mode, target+" --watch", flag).finish(true)
		})
	}
	t.Run("disabled", func(t *testing.T) {
		a, w := start(t, "webhook", nil)
		ready(t, a, w)
		w.checkReviews(t)
		stopManager(a, syscall.SIGTERM)
		if len(a.output) != 0 {
			t.Fatal("unexpected admission logs by default")
		}
	})
	t.Run("other-handlers", func(t *testing.T) {
		a, w := start(t, "webhook", nil, flag, "--webhook-tools")
		ready(t, a, w)
		w.send(t, "GET", "/webhook/started", "", nil, "", 200)
		w.send(t, "POST", "/webhook/check-message", "application/json", webhookJSON(t, object{"message": private}), "", 200)
		w.send(t, "POST", "/"+private, "application/json", []byte("{}"), "", 404)
		p := greeting("kai", "1", private)
		w.review(t, convertPath, object{"uid": private, "desiredAPIVersion": betaVersion, "objects": []object{p}})
		stopManager(a, syscall.SIGTERM)
		if len(a.output) != 0 {
			t.Fatal("logged non-admission request")
		}
	})
	uid := func(client, i int) string {
		return fmt.Sprintf("00000000-0000-4000-8000-%04x%08x", client, i)
	}
	burst := func(t *testing.T, w webhook, n int) {
		t.Helper()
		var group sync.WaitGroup
		failures := make(chan error, 4)
		for client := range 4 {
			group.Go(func() {
				for i := range n {
					allow := i%2 == 0
					message := private
					if !allow {
						message = " "
					}
					request := admissionRequest("CREATE", greeting("kai", "1", message))
					id := uid(client, i)
					request["uid"] = id
					raw, err := json.Marshal(reviewEnvelope(validatePath, request))
					if err != nil {
						failures <- err
						return
					}
					res, err := w.client.Post("https://"+w.address+validatePath, "application/json", bytes.NewReader(raw))
					if err != nil {
						failures <- err
						return
					}
					var reply struct {
						Response struct {
							UID     string
							Allowed *bool
						}
					}
					err = json.NewDecoder(io.LimitReader(res.Body, 65536)).Decode(&reply)
					res.Body.Close()
					if err != nil || res.StatusCode != 200 || reply.Response.UID != id || reply.Response.Allowed == nil || *reply.Response.Allowed != allow {
						failures <- fmt.Errorf("wrong admission response for %s: %d %v", id, res.StatusCode, err)
						return
					}
				}
			})
		}
		group.Wait()
		close(failures)
		for err := range failures {
			t.Error(err)
		}
	}
	t.Run("concurrent-attribution", func(t *testing.T) {
		a, w := start(t, "webhook", nil, flag)
		ready(t, a, w)
		const n = 8
		burst(t, w, n)
		stopManager(a, syscall.SIGTERM)
		// Different worker schedules can reorder decisions, but every
		// application UID must be paired with its own outcome exactly once.
		pending := map[string]bool{}
		for client := range 4 {
			for i := range n {
				pending[uid(client, i)] = i%2 == 0
			}
		}
		events := lines(a)
		var want []decision
		for _, e := range events {
			id, _ := e["uid"].(string)
			allowed, ok := pending[id]
			if !ok {
				t.Fatal("unexpected or repeated admission UID")
			}
			delete(pending, id)
			want = append(want, decision{"CREATE", id, allowed, false})
		}
		if len(pending) != 0 {
			t.Fatalf("missing %d admission decisions", len(pending))
		}
		verify(t, events, want...)
	})
	t.Run("blocked-stderr", func(t *testing.T) {
		read, write, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer read.Close()
		defer write.Close()
		a, w := start(t, "webhook", write, flag)
		ready(t, a, w)
		// Leave the pipe open without consuming any log bytes. Several concurrent
		// clients make independent decisions while the log destination is stalled.
		burst(t, w, 144)
		w.checkReviews(t)
		begin := time.Now()
		stopManager(a, syscall.SIGTERM)
		if elapsed := time.Since(begin); elapsed > 2*time.Second {
			t.Fatalf("shutdown delayed by blocked log destination: %s", elapsed)
		}
	})
}
