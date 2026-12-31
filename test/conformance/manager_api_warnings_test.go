package conformance

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Response headers are untrusted. Only the numeric code may cross the
// manager's log boundary. Keep the fixture values out of failure messages.
func TestManagerAPIWarnings(t *testing.T) {
	binary := clientBinary(t)
	const (
		flag      = "--log-api-warnings"
		discovery = "/apis/lab.example/v1"
		reader    = "--controller=reader,lab.example/v1,Person,dev,requests"
		once      = devController + " --cache"
		secret    = privateLogValue
	)
	warn := func(r request, codes ...int) request {
		for _, code := range codes {
			r.ResponseWriter.Header().Add("Warning", fmt.Sprintf("%03d %s %q", code, secret, secret))
		}
		return r
	}
	serve := func(r request, s string) { io.WriteString(r.ResponseWriter, s); close(r.done) }
	discover := func(a *reconcileAPI, codes ...int) {
		a.t.Helper()
		a.root = people
		serve(warn(a.expect("GET", discovery, nil), codes...), groupDiscovery)
	}
	record := func(code int) object { return object{"event": "api-warning", "code": code} }
	failure := object{"event": "failure"}
	check := func(a *reconcileAPI, want ...object) {
		a.t.Helper()
		lines := bytes.Split(a.output, []byte{'\n'})
		if len(lines) != len(want)+1 || len(lines[len(lines)-1]) != 0 || bytes.Contains(a.output, []byte(secret)) {
			a.t.Fatalf("unexpected or unsafe warning log, got %d complete lines, want %d", len(lines)-1, len(want))
		}
		for i, expected := range want {
			var got object
			if json.Unmarshal(lines[i], &got) != nil {
				a.t.Fatalf("invalid JSON log at line %d", i+1)
			}
			actual, _ := json.Marshal(got)
			exact, _ := json.Marshal(expected)
			if !bytes.Equal(actual, exact) {
				a.t.Fatalf("unexpected record at line %d, want %s", i+1, expected["event"])
			}
			if expected["event"] == "api-warning" && (bytes.Count(lines[i], []byte(`"code"`)) != 1 || bytes.Count(lines[i], []byte(`"event"`)) != 1) {
				a.t.Fatalf("duplicate warning keys at line %d", i+1)
			}
		}
	}
	codes := func(a *reconcileAPI, nums ...int) {
		a.t.Helper()
		var want []object
		for _, n := range nums {
			want = append(want, record(n))
		}
		check(a, want...)
	}
	t.Run("discovery-paged-list-write-conflict", func(t *testing.T) {
		a := startLogged(t, binary, "manager", once+" --list-page-size=1 --retry-base-ms=10", flag)
		discover(a, 299, 199, 299)
		q := url.Values{"limit": {"1"}, "labelSelector": {label + "=true"}}
		first := personList("list", ownerRoot("first"))
		first["metadata"].(object)["continue"] = secret + "+/="
		warn(a.expect("GET", people, q), 201).ok(first)
		q.Set("continue", secret+"+/=")
		warn(a.expect("GET", people, q), 202).ok(personList("list", repairTarget("dev")))
		warn(a.patch("kai", "2", object{key: privateMessage}), 203).reject(409)
		warn(a.get("kai"), 204).reject(404)
		a.finish(false)
		codes(a, 299, 199, 299, 201, 202, 203, 204)
	})
	t.Run("valid-neighbors-and-malformed-lines", func(t *testing.T) {
		a := startLogged(t, binary, "manager", once, flag)
		a.root = people
		r := a.expect("GET", discovery, nil)
		for _, line := range []string{
			`000 - "", 019 proxy:80 "a, b \"quoted\" \\ ok" "Mon, 01 Jan 2001 00:00:00 GMT"`,
			`299 - "one", malformed, 298 - "discarded"`, `broken`,
			`199 - "one", 199 - "one"`, `91 - "short"`, `201 - "unterminated`,
			"204 - \"control\u0085\"", `205 - "=?utf-8?Q?bad=0Aline?="`,
			`206 - "=?UTF-8?b?4piD?=", 999 - "écrit"`,
		} {
			r.ResponseWriter.Header().Add("Warning", line)
		}
		serve(r, groupDiscovery)
		a.page("").ok(personList("empty"))
		a.finish(false)
		codes(a, 0, 19, 299, 199, 199, 206, 999)
	})
	t.Run("bounded-per-response", func(t *testing.T) {
		a := startLogged(t, binary, "manager", once, flag)
		a.root = people
		r := a.expect("GET", discovery, nil)
		var want []int
		for i := range 19 {
			warn(r, 200+i)
			if i < 16 {
				want = append(want, 200+i)
			}
		}
		serve(r, groupDiscovery)
		warn(a.page(""), 100, 100).ok(personList("empty"))
		a.finish(false)
		codes(a, append(want, 100, 100)...)
	})
	t.Run("component-bounds", func(t *testing.T) {
		a := startLogged(t, binary, "manager", once, flag)
		a.root = people
		r := a.expect("GET", discovery, nil)
		h := r.ResponseWriter.Header()
		h.Add("Warning", `201 `+strings.Repeat("a", 256)+` "ok"`)
		h.Add("Warning", `202 `+strings.Repeat("a", 257)+` "too long"`)
		h.Add("Warning", `203 - "`+strings.Repeat("x", 2048)+`"`)
		h.Add("Warning", `204 - "`+strings.Repeat("x", 2049)+`"`)
		warn(r, 205)
		serve(r, groupDiscovery)
		a.page("").ok(personList("empty"))
		a.finish(false)
		codes(a, 201, 203, 205)
	})
	t.Run("field-budget", func(t *testing.T) {
		a := startLogged(t, binary, "manager", once, flag)
		a.root = people
		r := a.expect("GET", discovery, nil)
		// Each of the four valid fields is exactly 2048 bytes. The next
		// whole field and the rest of that response must be discarded.
		for i := range 4 {
			prefix := fmt.Sprintf("%03d - ", 210+i)
			r.ResponseWriter.Header().Add("Warning", prefix+`"`+strings.Repeat("x", 2048-len(prefix)-2)+`"`)
		}
		warn(r, 214, 215)
		serve(r, groupDiscovery)
		warn(a.page(""), 216).ok(personList("empty"))
		a.finish(false)
		codes(a, 210, 211, 212, 213, 216)
	})
	t.Run("shared-watch-reconnect-and-failure", func(t *testing.T) {
		a := startLogged(t, binary, "manager", devController+" "+ownerController+sharedFlags+" --api-watch-retries=1", flag, "--log-watch-errors")
		discover(a, 101)
		discover(a, 102)
		warn(a.page(""), 103).ok(personList("start"))
		discarded := warn(a.watch("start"), 104)
		discarded.ResponseWriter.Header().Set("Retry-After", "0")
		discarded.reject(429)
		w := warn(a.watch("start"), 105, 105)
		w.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"resourceVersion": secret + "+/="}})
		close(w.done)
		next := warn(a.watch(secret+"+/="), 106)
		next.sendEvent("ERROR", exchange{}.reject(410).response)
		close(next.done)
		warn(a.page(""), 107).ok(personList("fresh"))
		warn(a.watch("fresh"), 108).reject(403)
		a.finish(true)
		report := func(code int, action string) object {
			return object{"event": "watch-error", "apiVersion": personVersion, "kind": "Person", "namespace": "dev", "code": code, "action": action}
		}
		check(a, record(101), record(102), record(103), record(105), record(105), record(106), report(410, "relist"), record(107), record(108), report(403, "stop"), failure)
	})
	t.Run("dynamic-handshake", func(t *testing.T) {
		a := startLogged(t, binary, "manager", devController+sharedFlags+watchValueFlag, flag)
		discover(a)
		a.page("").ok(personList("root"))
		w := a.watch("root")
		p := indexedPerson("kai", "1", "site")
		w.sendEvent("ADDED", p)
		serve(warn(a.expect("GET", "/api/v1", nil), 110), coreDiscovery)
		warn(a.expect("GET", configsPath, nil), 111).ok(snapshot("items", dynamicConfig("site", "2", "primary")).response)
		read, dep := a.receive("GET", "root or watch"), a.receive("GET", "root or watch")
		if read.URL.Path == configsPath {
			read, dep = dep, read
		}
		if read.Method != "GET" || read.URL.Path != people+"/kai" || dep.Method != "GET" || dep.URL.Path != configsPath {
			t.Fatal("unexpected dynamic routing")
		}
		a.checkRequest(read, nil)
		a.checkRequest(dep, url.Values{"watch": {"true"}, "resourceVersion": {"items"}, "allowWatchBookmarks": {"true"}})
		warn(dep, 112)
		dep.sendEvent("BOOKMARK", object{"apiVersion": "v1", "kind": "ConfigMap", "metadata": object{"resourceVersion": "resumed"}})
		read.ok(p)
		a.patch("kai", "1", object{key: "primary"}).ok(p)
		close(dep.done)
		next := a.scopedWatches(map[string]watchScope{"resumed": {configsPath, false}})["resumed"]
		stopManager(a, syscall.SIGTERM, w, next)
		codes(a, 110, 111, 112)
	})
	t.Run("lease-create-and-release", func(t *testing.T) {
		a := startLogged(t, binary, "manager", electionArgs+" --leader-election-release-on-cancel --retry-period=4", flag)
		discover(a, 120)
		warn(a.leaseGet(), 121).reject(404)
		create, lease := a.leaseWrite("", "v1", 15, 0, "")
		warn(create, 122).reply(exchange{status: 201, response: lease})
		stream := a.leaderWatch()
		if err := a.cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		fresh := a.leaseGet()
		disconnected(t, stream)
		warn(fresh, 123).ok(lease)
		patch, ack := expectLeaseRelease(a, "v1", 0)
		warn(patch, 124).ok(ack)
		a.finish(false)
		codes(a, 120, 121, 122, 123, 124)
	})
	t.Run("http2-authenticated-and-trailer", func(t *testing.T) {
		leaf, ca := clientChain(t, "127.0.0.1")
		token := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(token, []byte(secret), 0600); err != nil {
			t.Fatal(err)
		}
		a := &reconcileAPI{token: secret}
		var stdout bytes.Buffer
		a.queueAPI = startScriptedOutput(t, binary, 15*time.Second, &stdout, nil, func(s *httptest.Server) ([]string, []string) {
			startProtocolServer(t, s, leaf, "http2")
			return []string{"manager", s.URL, reader, "--cache", "--http2", ca, "--token-file=" + token, flag}, nil
		})
		discover(a, 299, 199)
		warn(a.expect("GET", people, nil), 299, 299).ok(personList("roots", ownerRoot("read")))
		r := a.get("read")
		r.ResponseWriter.Header().Set("Trailer", "Warning")
		r.WriteHeader(200)
		if err := json.NewEncoder(r.ResponseWriter).Encode(ownerRoot("read")); err != nil {
			t.Fatal(err)
		}
		warn(r, 123)
		close(r.done)
		a.finish(false)
		if stdout.Len() != 0 {
			t.Fatal("unexpected standard output")
		}
		codes(a, 299, 199, 299, 299)
	})
	t.Run("worker-retry-and-reconcile-order", func(t *testing.T) {
		a := startLogged(t, binary, "manager", reader+" --cache --api-max-retries=1", flag, "--log-reconciles", "--log-field=pool=tasks")
		discover(a, 220)
		warn(a.expect("GET", people, nil), 221).ok(personList("roots", ownerRoot("read")))
		retry := warn(a.get("read"), 222)
		retry.ResponseWriter.Header().Set("Retry-After", "0")
		retry.reject(503)
		warn(a.get("read"), 223, 224).ok(ownerRoot("read"))
		a.finish(false)
		lines := bytes.Split(a.output, []byte{'\n'})
		var start, finish object
		if len(lines) != 7 || json.Unmarshal(lines[2], &start) != nil || json.Unmarshal(lines[5], &finish) != nil {
			t.Fatal("expected six interleaved JSON records")
		}
		id, _ := start["reconcileID"].(string)
		elapsed, ok := finish["elapsedNanos"].(float64)
		if id == "" || !ok || elapsed < 0 {
			t.Fatal("invalid reconcile metadata")
		}
		attempt := func(event string) object {
			return object{"event": event, "controller": "reader", "namespace": "dev", "name": "read", "reconcileID": id, "fields": object{"pool": "tasks"}}
		}
		last := attempt("finish")
		last["elapsedNanos"], last["result"], last["timedOut"], last["terminal"] = int64(elapsed), "success", false, false
		check(a, record(220), record(221), attempt("start"), record(223), record(224), last)
	})
	t.Run("exhausted-retry", func(t *testing.T) {
		a := startLogged(t, binary, "manager", once+" --api-max-retries=1", flag)
		for _, code := range []int{210, 211} {
			r := warn(a.expect("GET", discovery, nil), code)
			r.ResponseWriter.Header().Set("Retry-After", "0")
			r.reject(429)
		}
		a.finish(true)
		check(a, record(211), failure)
	})
	for _, stage := range []string{"disabled", "enabled"} {
		t.Run(stage+"-retry-success", func(t *testing.T) {
			args := once + " --api-max-retries=1"
			if stage == "enabled" {
				args += " " + flag
			}
			a := startLogged(t, binary, "manager", args)
			first := warn(a.expect("GET", discovery, nil), 230)
			first.ResponseWriter.Header().Set("Retry-After", "0")
			first.reject(429)
			discover(a, 231)
			retry := warn(a.page(""), 232)
			retry.ResponseWriter.Header().Set("Retry-After", "0")
			retry.reject(503)
			warn(a.page(""), 233).ok(personList("root", repairTarget("dev")))
			warn(a.patch("kai", "2", object{key: privateMessage}), 234).ok(ownerRoot("kai"))
			a.finish(false)
			if stage == "enabled" {
				codes(a, 231, 233, 234)
			} else {
				check(a)
			}
		})
	}
	for _, stage := range []string{"malformed-success", "denied", "redirect", "truncated"} {
		t.Run(stage, func(t *testing.T) {
			a := startLogged(t, binary, "manager", once, flag)
			r := warn(a.expect("GET", discovery, nil), 214)
			switch stage {
			case "malformed-success":
				serve(r, "{"+secret)
			case "denied":
				denied := exchange{}.reject(403)
				denied.response["message"] = secret
				r.reply(denied)
			case "redirect":
				r.ResponseWriter.Header().Set("Location", discovery+"?private="+secret)
				r.WriteHeader(302)
				close(r.done)
			case "truncated":
				r.ResponseWriter.Header().Set("Content-Length", "1024")
				serve(r, secret)
			}
			a.finish(true)
			if stage == "denied" || stage == "malformed-success" {
				check(a, record(214), failure)
			} else {
				check(a, failure)
			}
		})
	}
	for name, opts := range map[string][]string{
		"duplicate": {flag, flag}, "no-reconciles": {flag, "--log-field=team=dev"},
		"mixed": {flag, flag + "=true"}, "unrecognized": {flag, "--unknown"},
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			a := startLogged(t, binary, "manager", once, opts...)
			a.finish(true)
			check(a, failure)
		})
	}
	for name, value := range map[string]string{"true": "true", "empty": "", "false": "false"} {
		t.Run("invalid-assigned-"+name, func(t *testing.T) {
			a := startLogged(t, binary, "manager", once, flag+"="+value)
			a.finish(true)
			if len(a.output) == 0 || json.Valid(a.output) {
				t.Fatal("valued option should leave the ordinary CLI error policy in place")
			}
		})
	}
	for host, args := range map[string]string{"requests": personVersion + " Person dev --watch", "assignments": "dev --watch", "operator": "dev --watch"} {
		t.Run("invalid-"+host, func(t *testing.T) { startLogged(t, binary, host, args, flag).finish(true) })
	}
}
