package conformance

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestAdmissionLogConstructor(t *testing.T) {
	binary := clientBinary(t)
	const (
		sink      = "--log-admission"
		option    = "--admission-log-constructor="
		operation = option + "operation"
		off       = option + "off"
		private   = privateLogValue
		discovery = "/apis/lab.example/v1"
	)
	cfg, cert, keyFile := webhookCert(t)
	start := func(t *testing.T, host string, flags ...string) (*reconcileAPI, webhook) {
		t.Helper()
		l := loopback(t)
		w := webhook{l.Addr().String(), cfg, &http.Client{Transport: &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true}, Timeout: 4 * time.Second}}
		l.Close()
		var stdout bytes.Buffer
		q := startScriptedOutput(t, binary, 20*time.Second, &stdout, nil, func(s *httptest.Server) ([]string, []string) {
			s.Start()
			args := []string{host, w.address, cert, keyFile}
			if host != "webhook" {
				target := devController
				if host == "operator" {
					target = "dev"
				}
				args = []string{host, strings.TrimPrefix(s.URL, "http://127.0.0.1:"), target, "--watch", "--webhook-bind-address=" + w.address, cert, keyFile}
			}
			return append(args, flags...), nil
		})
		t.Cleanup(func() {
			select {
			case <-q.exited:
				if stdout.Len() != 0 || bytes.Contains(q.output, []byte(private)) {
					t.Error("unexpected stdout or sensitive admission data in log")
				}
			default:
			}
		})
		return &reconcileAPI{queueAPI: q}, w
	}
	ready := func(a *reconcileAPI, w webhook) {
		a.t.Helper()
		end := time.Now().Add(4 * time.Second)
		for {
			res, err := w.client.Get("https://" + w.address + "/healthz")
			if err == nil {
				res.Body.Close()
				if res.StatusCode != 200 {
					a.t.Fatal("webhook not healthy")
				}
				return
			}
			select {
			case <-a.exited:
				a.t.Fatal("webhook stopped at startup")
			case <-time.After(15 * time.Millisecond):
				if time.Now().After(end) {
					a.t.Fatal("webhook startup timeout")
				}
			}
		}
	}
	records := func(a *reconcileAPI) []object {
		a.t.Helper()
		var result []object
		for line := range bytes.Lines(a.output) {
			var event object
			if !bytes.HasSuffix(line, []byte{'\n'}) || json.Unmarshal(line, &event) != nil {
				a.t.Fatal("expected JSONL decision records")
			}
			result = append(result, event)
		}
		return result
	}
	type outcome struct {
		op               string
		allowed, patched bool
	}
	validID := regexp.MustCompile(`^a-[1-9][0-9]*$`)
	check := func(t *testing.T, events []object, want map[string]outcome, fields bool) {
		t.Helper()
		seen := map[string]bool{}
		for _, event := range events {
			uid, ok := event["uid"].(string)
			result, known := want[uid]
			id, _ := event["admissionID"].(string)
			if !ok || !known || !validID.MatchString(id) || seen[id] {
				t.Fatal("missing or repeated request identity")
			}
			seen[id] = true
			expected := object{"event": "admission", "admissionID": id, "uid": uid, "apiVersion": personVersion, "kind": "Greeting", "operation": result.op, "allowed": result.allowed, "patched": result.patched}
			if fields {
				expected["fields"] = object{"operation": result.op, "kind": "Greeting"}
			}
			if !reflect.DeepEqual(event, expected) {
				t.Fatal("incorrect decision or unexpected constructor fields")
			}
			delete(want, uid)
		}
		if len(want) != 0 {
			t.Fatalf("missing %d decision records", len(want))
		}
	}
	for _, host := range []string{"webhook", "manager", "operator"} {
		for _, mode := range []string{"operation", "off", "legacy"} {
			t.Run(host+"-"+mode, func(t *testing.T) {
				flags := []string{sink}
				if mode != "legacy" {
					flags = append(flags, option+mode)
				}
				a, w := start(t, host, flags...)
				var held []request
				if host == "webhook" {
					ready(a, w)
				} else {
					held = append(held, a.expect("GET", discovery, nil))
				}
				invalid := admissionRequest("CREATE", greeting(private, "1", private))
				invalid["dryRun"] = private
				w.send(t, "POST", validatePath, "application/json", webhookJSON(t, reviewEnvelope(validatePath, invalid)), "", 400)
				// A noncanonical UID must be echoed on the wire and redacted in logs.
				req := admissionRequest("UPDATE", greeting(private, "1", " "))
				req["uid"] = private + "\n{}"
				req["requestKind"] = object{"group": private, "kind": private, "version": "v1"}
				if w.review(t, auditPath, req)["allowed"] != false {
					t.Fatal("expected policy denial")
				}
				create := admissionRequest("CREATE", greeting(private, "1", nil))
				const id = "9FBB9CC8-AB90-CADE-8490-92001C789AAA"
				create["uid"] = id
				if reply := w.review(t, mutatePath, create); reply["allowed"] != true || reply["patch"] == nil {
					t.Fatal("expected mutation")
				}
				stopManager(a, syscall.SIGTERM, held...)
				want := map[string]outcome{}
				if mode != "off" {
					want = map[string]outcome{"": {"UPDATE", false, false}, id: {"CREATE", true, true}}
				}
				check(t, records(a), want, mode == "operation")
			})
		}
	}
	t.Run("concurrent-attribution", func(t *testing.T) {
		a, w := start(t, "webhook", operation, sink)
		ready(a, w)
		want := map[string]outcome{}
		var group sync.WaitGroup
		// Use four clients and mixed operations. Compare by UID, independent
		// of response order, including decisions for denied requests.
		for client := range 4 {
			var requests []*http.Request
			var decisions []outcome
			var ids []string
			for i := range 6 {
				id := fmt.Sprintf("00000000-0000-4000-8000-%04x%08x", client, i)
				op := []string{"CREATE", "UPDATE", "DELETE"}[(client+i)%3]
				allowed := op == "DELETE" || i%2 == 0
				message := private
				if !allowed {
					message = " "
				}
				review := admissionRequest(op, greeting(private, "1", message))
				if op == "DELETE" {
					delete(review, "object")
				}
				review["uid"], review["name"], review["namespace"] = id, private, private
				review["userInfo"] = object{"username": private, "groups": []string{private}, "extra": object{"scope": []string{private}}}
				review["options"] = object{"fieldManager": private}
				data := webhookJSON(t, reviewEnvelope(auditPath, review))
				r, err := http.NewRequestWithContext(t.Context(), "POST", "https://"+w.address+auditPath+"?id="+private, bytes.NewReader(data))
				if err != nil {
					t.Fatal(err)
				}
				r.Header.Set("Content-Type", "application/json")
				r.Header.Set("Authorization", "Bearer "+private)
				r.Header.Set("Audit-ID", private)
				want[id] = outcome{op, allowed, false}
				requests = append(requests, r)
				ids = append(ids, id)
				decisions = append(decisions, want[id])
			}
			group.Go(func() {
				for i, r := range requests {
					res, err := w.client.Do(r)
					if err != nil {
						t.Error("concurrent review failed")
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
					if err != nil || res.StatusCode != 200 || reply.Response.UID != ids[i] || reply.Response.Allowed == nil || *reply.Response.Allowed != decisions[i].allowed {
						t.Error("decision or UID crossed requests")
					}
				}
			})
		}
		group.Wait()
		stopManager(a, syscall.SIGTERM)
		check(t, records(a), want, true)
	})
	for _, mode := range []string{"operation", "off"} {
		t.Run("mixed-"+mode, func(t *testing.T) {
			a, w := start(t, "manager", sink, option+mode, "--cache", "--log-reconciles", "--log-field=pool=tasks", "--log-watch-errors")
			a.discover(discovery, groupDiscovery, people)
			stream := a.leaderWatch()
			p := personObject("kai", "1", object{"message": private}, nil)
			stream.sendEvent("ADDED", p)
			held := a.patch("kai", "1", object{key: private})
			review := admissionRequest("DELETE", nil)
			delete(review, "object")
			if w.review(t, validatePath, review)["allowed"] != true {
				t.Fatal("expected deletion admission")
			}
			held.ok(p)
			stream.sendEvent("ERROR", exchange{}.reject(429).response)
			close(stream.done)
			resumed := a.watch("1")
			stopManager(a, syscall.SIGTERM, resumed)
			var admissions []object
			var attempt string
			finish, watch := false, false
			for _, e := range records(a) {
				switch e["event"] {
				case "admission":
					admissions = append(admissions, e)
				case "start", "finish":
					if !reflect.DeepEqual(e["fields"], object{"pool": "tasks"}) {
						t.Fatal("admission fields leaked into reconcile log")
					}
					if e["event"] == "start" {
						if attempt != "" {
							t.Fatal("duplicate start")
						}
						attempt, _ = e["reconcileID"].(string)
					} else {
						if finish || attempt == "" || e["reconcileID"] != attempt || e["result"] != "success" {
							t.Fatal("missing or incorrect reconcile attempt")
						}
						finish = true
					}
				case "watch-error":
					if watch || e["code"] != float64(429) || e["action"] != "retry" || e["fields"] != nil {
						t.Fatal("incorrect watch error")
					}
					watch = true
				default:
					t.Fatal("unexpected record")
				}
			}
			if !finish || !watch {
				t.Fatal("missing non-admission logs")
			}
			want := map[string]outcome{}
			if mode == "operation" {
				want[""] = outcome{"DELETE", true, false}
			}
			check(t, admissions, want, true)
		})
	}
	t.Run("off-keeps-failure", func(t *testing.T) {
		a, _ := start(t, "operator", off, sink)
		a.expect("GET", discovery, nil).reject(403)
		a.finish(true)
		checkClientJSON(t, a.output, `{"event":"failure"}`)
	})
	for name, invalid := range map[string][]string{
		"empty": {option}, "bare": {"--admission-log-constructor"}, "unknown": {option + "resource"}, "uppercase": {option + "Operation"}, "suffix": {operation + ",off"}, "control": {option + "operation\n" + private}, "duplicate": {operation, operation}, "conflict": {off, operation},
	} {
		t.Run("reject-"+name, func(t *testing.T) {
			a, _ := start(t, "webhook", append(invalid, sink)...)
			a.finish(true)
			checkClientJSON(t, a.output, `{"event":"failure"}`)
		})
	}
	for _, host := range []string{"webhook", "manager", "operator"} {
		t.Run("missing-sink-"+host, func(t *testing.T) {
			a, _ := start(t, host, operation)
			a.finish(true)
		})
		if host == "webhook" {
			continue
		}
		t.Run("missing-webhook-"+host, func(t *testing.T) {
			target := devController
			if host == "operator" {
				target = "dev"
			}
			a := startLogged(t, binary, host, target+" --watch", operation, sink)
			a.finish(true)
			checkClientJSON(t, a.output, `{"event":"failure"}`)
		})
	}
}
