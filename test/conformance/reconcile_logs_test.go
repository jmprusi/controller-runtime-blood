package conformance

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const privateLogValue = "sensitive-only-in-fixture"

func startLogged(t *testing.T, binary, command, args string, options ...string) *reconcileAPI {
	t.Helper()
	var stdout bytes.Buffer
	q := startScriptedOutput(t, binary, 15*time.Second, &stdout, nil, func(s *httptest.Server) ([]string, []string) {
		s.Start()
		argv := []string{command, strings.TrimPrefix(s.URL, "http://127.0.0.1:")}
		return append(append(argv, strings.Fields(args)...), options...), nil
	})
	t.Cleanup(func() {
		// Successful cases join the process before reading either buffer.
		select {
		case <-q.exited:
			if stdout.Len() > 0 {
				t.Error("unexpected output on stdout")
			}
			if bytes.Contains(q.output, []byte(privateLogValue)) {
				t.Error("sensitive API content in logs")
			}
		default:
		}
	})
	return &reconcileAPI{queueAPI: q}
}

// Reconcile events identify one attempt. Repeated reads of a key must get
// new IDs, and parallel callbacks may interleave entire lines only.
func TestReconcileLogs(t *testing.T) {
	binary := clientBinary(t)
	const (
		flag      = "--log-reconciles"
		reader    = "--controller=reader,lab.example/v1,Person,dev,requests"
		discovery = "/apis/lab.example/v1"
		private   = privateLogValue
	)
	type outcome struct {
		result                 string
		terminal, timeout, app bool
		minimum                time.Duration
	}
	success := outcome{result: "success"}
	check := func(a *reconcileAPI, controller string, fields object, want map[string][]outcome, parallel bool) {
		t := a.t
		t.Helper()
		data := a.output
		if len(data) == 0 || data[len(data)-1] != '\n' {
			t.Fatal("missing newline-terminated logs")
		}
		started := map[string]string{}
		pending := map[string]bool{}
		app := map[string]bool{}
		overlap := false
		for line := range bytes.SplitSeq(data[:len(data)-1], []byte{'\n'}) {
			var record object
			if err := json.Unmarshal(line, &record); err != nil {
				t.Fatalf("invalid JSON log: %v", err)
			}
			id, _ := record["reconcileID"].(string)
			name, _ := record["name"].(string)
			if id == "" || len(want[name]) == 0 {
				t.Fatalf("missing attempt ID or unexpected key %q", name)
			}
			next := want[name][0]
			event := record["event"]
			expected := object{"event": event, "controller": controller, "namespace": "dev", "name": name, "fields": fields, "reconcileID": id}
			switch event {
			case "start":
				if _, seen := started[id]; seen || pending[name] {
					t.Fatal("duplicate attempt ID or concurrent same-key reconcile")
				}
				started[id], pending[name] = name, true
				if len(pending) > 1 {
					overlap = true
				}
			case "application", "finish":
				if started[id] != name || !pending[name] {
					t.Fatal("unmatched or out-of-order attempt log")
				}
				if event == "application" {
					if !next.app || app[id] {
						t.Fatalf("unexpected application record for %s", name)
					}
					expected["message"] = "greeting-reconcile"
					app[id] = true
				} else {
					if app[id] != next.app {
						t.Fatalf("unexpected application record count for %s", name)
					}
					elapsed, ok := record["elapsedNanos"].(float64)
					if !ok || elapsed < float64(next.minimum) || elapsed > float64(15*time.Second) {
						t.Fatalf("invalid duration %v ns", elapsed)
					}
					expected["elapsedNanos"] = int64(elapsed)
					expected["result"], expected["terminal"], expected["timedOut"] = next.result, next.terminal, next.timeout
					started[id] = ""
					delete(pending, name)
					want[name] = want[name][1:]
				}
			default:
				t.Fatalf("unexpected event %v", event)
			}
			encoded, err := json.Marshal(expected)
			if err != nil {
				t.Fatal(err)
			}
			checkClientJSON(t, line, string(encoded))
		}
		for name, left := range want {
			if len(left) != 0 {
				t.Fatalf("%s: %d attempts missing", name, len(left))
			}
		}
		if parallel && !overlap {
			t.Fatal("concurrent attempts did not overlap in logs")
		}
	}
	fatal := func(a *reconcileAPI) {
		a.t.Helper()
		a.finish(true)
		if bytes.Count(a.output, []byte{'\n'}) != 1 || !bytes.HasSuffix(a.output, []byte{'\n'}) {
			a.t.Fatal("expected a single sanitized failure record")
		}
		checkClientJSON(a.t, a.output, `{"event":"failure"}`)
	}
	t.Run("concurrent-terminal-and-retry", func(t *testing.T) {
		a := startLogged(t, binary, "manager", reader+" --cache --workers=2 --retry-base-ms=20 --max-attempts=2", "--log-field=op.env-1=x=y", flag, "--log-field=owner_name=team with \"quotes\"")
		a.discover(discovery, groupDiscovery, people)
		x, y := ownerRoot("first"), ownerRoot("second")
		x["sensitive"] = private
		a.expect("GET", people, nil).ok(personList("roots", x, y))
		one, two := a.receive("GET", "first worker"), a.receive("GET", "second worker")
		if one.URL.Path == people+"/second" {
			one, two = two, one
		}
		if one.Method != "GET" || two.Method != "GET" || one.URL.Path != people+"/first" || two.URL.Path != people+"/second" {
			t.Fatalf("unexpected work %s and %s", one.URL, two.URL)
		}
		a.checkRequest(one, nil)
		a.checkRequest(two, nil)
		problem := object{"apiVersion": "v1", "kind": "Status", "status": "Failure", "message": private}
		time.Sleep(35 * time.Millisecond)
		two.reply(exchange{status: 400, response: problem})
		one.reply(exchange{status: 503, response: problem})
		a.get("first").ok(x)
		a.finish(false)
		check(a, "reader", object{"op.env-1": "x=y", "owner_name": "team with \"quotes\""}, map[string][]outcome{
			"first":  {{result: "error", minimum: 25 * time.Millisecond}, success},
			"second": {{result: "error", terminal: true, minimum: 25 * time.Millisecond}},
		}, true)
	})
	t.Run("deadline-then-absent", func(t *testing.T) {
		a := startLogged(t, binary, "manager", reader+" --cache --reconcile-timeout-ms=300 --retry-base-ms=15 --max-attempts=2", flag)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("roots", ownerRoot("slow")))
		disconnected(t, a.get("slow"))
		a.get("slow").reject(404)
		a.finish(false)
		check(a, "reader", object{}, map[string][]outcome{"slow": {{result: "error", timeout: true, minimum: 250 * time.Millisecond}, success}}, false)
	})
	for _, command := range []string{"operator", "manager"} {
		t.Run(command+"-application", func(t *testing.T) {
			args, controller := "dev --max-attempts=2 --retry-base-ms=20", "greetings"
			if command == "manager" {
				args = "--controller=writer,lab.example/v1,Greeting,dev,greeting --cache --max-attempts=2 --retry-base-ms=20"
				controller = "writer"
			}
			a := startLogged(t, binary, command, args, flag, "--log-field=region=dev")
			a.discover(discovery, greetingDiscovery, greetings)
			p := greeting("kai", "1", nil)
			p["private"] = private
			a.expect("GET", greetings, nil).ok(greetingList("roots", p))
			operatorMutation(a, "PATCH", greetings+"/kai/status", object{"metadata": object{"resourceVersion": "1"}, "status": greetingStatus(3, "InvalidSpec")}).reject(409)
			a.get("kai").reject(404)
			a.finish(false)
			check(a, controller, object{"region": "dev"}, map[string][]outcome{"kai": {{result: "error", app: true}, success}}, false)
		})
	}
	t.Run("requeue-after", func(t *testing.T) {
		slot := loopback(t)
		addr := slot.Addr().String()
		slot.Close()
		a := startLogged(t, binary, "manager", reader+sharedFlags+" --verify-after-ms=100", flag, metricsFlag+addr)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("roots"))
		stream := a.scopedWatches(map[string]watchScope{"roots": {people, false}})["roots"]
		p := ownerRoot("kai")
		stream.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.get("kai").reject(404)
		managerMetrics(t, addr, 1, map[string]controllerSamples{"reader": {ready: 1, success: 2}})
		stopManager(a, syscall.SIGTERM, stream)
		check(a, "reader", object{}, map[string][]outcome{"kai": {{result: "requeue_after"}, success}}, false)
	})
	t.Run("disabled", func(t *testing.T) {
		a := startLogged(t, binary, "manager", reader+" --cache")
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("roots", ownerRoot("ordinary")))
		a.get("ordinary").reject(404)
		a.finish(false)
		if len(a.output) != 0 {
			t.Fatal("logs emitted without flag")
		}
	})
	t.Run("fatal-discovery", func(t *testing.T) {
		a := startLogged(t, binary, "manager", reader+" --cache", flag)
		a.expect("GET", discovery, nil).reply(exchange{status: 403, response: object{"kind": "Status", "apiVersion": "v1", "message": private, "code": 403, "status": "Failure"}})
		fatal(a)
	})
	tags := []string{flag}
	fields := object{}
	for i := range 16 {
		key := strings.Repeat("x", 62) + string(rune('a'+i))
		value := strings.Repeat("z", 128)
		fields[key] = value
		tags = append(tags, "--log-field="+key+"="+value)
	}
	t.Run("max-fields", func(t *testing.T) {
		a := startLogged(t, binary, "manager", reader+" --cache", tags...)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("roots", ownerRoot("full")))
		a.get("full").reject(404)
		a.finish(false)
		check(a, "reader", fields, map[string][]outcome{"full": {success}}, false)
	})
	t.Run("blocked-stderr", func(t *testing.T) {
		// Leave the read end open but never drain it. These records exceed
		// the local pipe buffer. Neither reconciliation nor shutdown should
		// depend on a log reader making progress.
		read, write, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer read.Close()
		defer write.Close()
		var stdout bytes.Buffer
		q := startScriptedOutput(t, binary, 15*time.Second, &stdout, write, func(s *httptest.Server) ([]string, []string) {
			s.Start()
			argv := []string{"manager", strings.TrimPrefix(s.URL, "http://127.0.0.1:"), reader, "--watch", "--cache", "--share-informers"}
			return append(argv, tags...), nil
		})
		a := &reconcileAPI{queueAPI: q}
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("roots"))
		stream := a.scopedWatches(map[string]watchScope{"roots": {people, false}})["roots"]
		for i := range 96 {
			name := "key-" + strconv.Itoa(i)
			item := ownerRoot(name)
			item["metadata"].(object)["resourceVersion"] = strconv.Itoa(i + 2)
			stream.sendEvent("ADDED", item)
			a.get(name).reject(404)
		}
		last := ownerRoot("last")
		last["metadata"].(object)["resourceVersion"] = "100"
		stream.sendEvent("ADDED", last)
		held := a.get("last")
		started := time.Now()
		stopManager(a, syscall.SIGTERM, stream, held)
		if elapsed := time.Since(started); elapsed > 2*time.Second {
			t.Fatalf("shutdown delayed by blocked stderr for %s", elapsed)
		}
		if stdout.Len() != 0 {
			t.Fatal("blocked logs redirected to stdout")
		}
	})
	for name, options := range map[string][]string{
		"dup":            {flag, flag},
		"missing-equals": {flag, "--log-field=foo"},
		"empty-key":      {flag, "--log-field==v"},
		"empty-value":    {flag, "--log-field=key="},
		"dup-key":        {flag, "--log-field=env=dev", "--log-field=env=prod"},
		"leading-digit":  {flag, "--log-field=1x=v"},
		"slash":          {flag, "--log-field=example/key=v"},
		"too-many":       append(tags, "--log-field=over=test"),
		"long-key":       {flag, "--log-field=" + strings.Repeat("x", 64) + "=a"},
		"long-value":     {flag, "--log-field=key=" + strings.Repeat("x", 129)},
		"control":        {flag, "--log-field=key=" + private + "\nx"},
		"non-ascii":      {flag, "--log-field=key=é"},
	} {
		t.Run("reject-"+name, func(t *testing.T) { fatal(startLogged(t, binary, "manager", reader+" --cache", options...)) })
	}
	for name, options := range map[string][]string{"assigned": {flag + "=true"}, "field-only": {"--log-field=env=dev"}} {
		t.Run("reject-"+name, func(t *testing.T) { startLogged(t, binary, "operator", "dev", options...).finish(true) })
	}
}
