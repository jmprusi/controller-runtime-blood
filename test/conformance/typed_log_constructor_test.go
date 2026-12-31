package conformance

import (
	"bytes"
	"encoding/json"
	"io"
	"maps"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The typed log constructor discloses a decimal shard, never the projected
// target. The namespaced source controller chooses its own fields separately.
func TestTypedLogConstructor(t *testing.T) {
	binary := clientBinary(t)
	const (
		projection  = "assignments"
		typed       = "assignments/typed"
		enable      = "--log-reconciles"
		constructor = "--log-constructor="
		shard       = constructor + typed + ",shard"
		hidden      = "unlogged-target.example"
	)
	start := func(t *testing.T, flags ...string) (*reconcileAPI, request, string) {
		t.Helper()
		slot := loopback(t)
		addr := slot.Addr().String()
		slot.Close()
		a := startLogged(t, binary, projection, "dev --watch --retry-base-ms=20 --max-attempts=2 "+metricsFlag+addr, flags...)
		a.discover("/apis/lab.example/v1", assignmentDiscovery, configsPath)
		a.expect("GET", assignmentPath, nil).ok(assignmentList("start"))
		w := a.scopedWatches(map[string]watchScope{"start": {assignmentPath, false}})["start"]
		return a, w, addr
	}
	stop := func(a *reconcileAPI, w request, addr string, roots, tries, retries int) {
		a.t.Helper()
		queueMetrics(a.t, addr, map[string]queueProgress{
			projection: {adds: roots, taken: roots, done: roots},
			typed:      {adds: tries, taken: tries, done: tries, retries: retries},
		})
		stopManager(a, syscall.SIGTERM, w)
	}
	type attempt struct {
		controller, key, outcome string
	}
	check := func(a *reconcileAPI, base, source object, want ...attempt) {
		t := a.t
		t.Helper()
		if bytes.Contains(a.output, []byte(hidden)) {
			t.Fatal("projected target leaked")
		}
		// Different callbacks may interleave whole records. Index by ID,
		// keeping each attempt's record order and validating the complete shape.
		byID := map[string][]object{}
		var starts []string
		for line := range bytes.Lines(a.output) {
			var event object
			if !bytes.HasSuffix(line, []byte{'\n'}) || json.Unmarshal(line, &event) != nil {
				t.Fatal("expected JSON lines")
			}
			id, _ := event["reconcileID"].(string)
			if id == "" || strings.Contains(id, hidden) || strings.Contains(id, privateLogValue) {
				t.Fatal("missing or unsafe attempt ID")
			}
			if len(byID[id]) == 0 {
				starts = append(starts, id)
			}
			byID[id] = append(byID[id], event)
		}
		// A projection may finish before or after its typed callback begins.
		var ordered []string
		for _, stage := range []string{projection, typed} {
			for _, id := range starts {
				if byID[id][0]["controller"] == stage {
					ordered = append(ordered, id)
				}
			}
		}
		if len(ordered) != len(want) || len(byID) != len(want) {
			t.Fatalf("got %d distinct IDs for %d attempts", len(byID), len(want))
		}
		for index, expected := range want {
			fields := maps.Clone(base)
			ns, name := "", ""
			events := []string{"start", "application", "finish"}
			if expected.controller == projection {
				maps.Copy(fields, source)
				ns, name = "dev", expected.key
				events = []string{"start", "finish"}
			} else {
				fields["shard"] = expected.key
			}
			// Each watch event arrives after the preceding request has
			// reached the API, so first records within a stage are ordered.
			id := ordered[index]
			rows := byID[id]
			if len(rows) != len(events) {
				t.Fatalf("expected %d records for %s %s %s, got %d", len(events), expected.controller, expected.key, expected.outcome, len(rows))
			}
			for i, event := range events {
				record := object{"event": event, "controller": expected.controller, "namespace": ns, "name": name, "fields": fields, "reconcileID": id}
				switch event {
				case "application":
					record["message"] = "assignment-reconcile"
				case "finish":
					elapsed, ok := rows[i]["elapsedNanos"].(float64)
					if !ok || elapsed < 0 || elapsed > float64(15*time.Second) || expected.outcome == "timeout" && elapsed < float64(300*time.Millisecond) {
						t.Fatalf("invalid duration %v", elapsed)
					}
					record["elapsedNanos"], record["terminal"], record["timedOut"] = float64(int64(elapsed)), expected.outcome == "terminal", expected.outcome == "timeout"
					record["result"] = "success"
					if expected.outcome != "success" {
						record["result"] = "error"
					}
				}
				if !reflect.DeepEqual(rows[i], record) {
					t.Fatalf("unexpected %s record for %s %s: got %v, want %v", event, expected.controller, expected.key, rows[i], record)
				}
			}
		}
	}
	t.Run("parallel-adjacent-shards", func(t *testing.T) {
		a, w, addr := start(t, shard, enable, "--workers=2", "--log-field=pool=alpha=1", constructor+projection+",resource")
		w.sendEvent("ADDED", assignmentRoot("first", "1", hidden, int64(9007199254740992)))
		a.discover("/api/v1", coreDiscovery, configsPath)
		held := a.get(hidden)
		w.sendEvent("ADDED", assignmentRoot("second", "2", hidden, int64(9007199254740993)))
		r := a.receive("GET", "other shard")
		if r.Method == "GET" && r.URL.Path == "/api/v1" {
			a.checkRequest(r, nil)
			io.WriteString(r.ResponseWriter, coreDiscovery)
			close(r.done)
			r = a.get(hidden)
		}
		if r.Method != "GET" || r.URL.Path != configsPath+"/"+hidden {
			t.Fatalf("unexpected %s %s", r.Method, r.URL)
		}
		a.checkRequest(r, nil)
		r.reply(exchange{status: 403, response: object{"apiVersion": "v1", "kind": "Status", "status": "Failure", "code": 403, "message": privateLogValue}})
		held.reject(404)
		stop(a, w, addr, 2, 2, 0)
		check(a, object{"pool": "alpha=1"}, object{"controllerGroup": "lab.example", "controllerKind": "ShardAssignment"},
			attempt{projection, "first", "success"}, attempt{projection, "second", "success"},
			attempt{typed, "9007199254740992", "success"}, attempt{typed, "9007199254740993", "terminal"})
	})
	t.Run("timeout-retry", func(t *testing.T) {
		a, w, addr := start(t, enable, "--reconcile-timeout-ms=350", shard)
		w.sendEvent("ADDED", assignmentRoot("visible", "1", hidden, int64(9223372036854775807)))
		a.discover("/api/v1", coreDiscovery, configsPath)
		disconnected(t, a.get(hidden))
		a.get(hidden).reject(404)
		stop(a, w, addr, 1, 2, 1)
		check(a, object{}, nil, attempt{projection, "visible", "success"}, attempt{typed, "9223372036854775807", "timeout"}, attempt{typed, "9223372036854775807", "success"})
	})
	flags := []string{enable, constructor + projection + ",off", shard}
	fields := object{}
	for i := range 15 {
		k := "static" + strconv.Itoa(i)
		flags = append(flags, "--log-field="+k+"=value")
		fields[k] = "value"
	}
	t.Run("zero-shard-max-fields-projection-off", func(t *testing.T) {
		a, w, addr := start(t, flags...)
		w.sendEvent("ADDED", assignmentRoot("quiet", "1", hidden, 0))
		a.discover("/api/v1", coreDiscovery, configsPath)
		a.get(hidden).reject(404)
		stop(a, w, addr, 1, 1, 0)
		check(a, fields, nil, attempt{typed, "0", "success"})
	})
	t.Run("reject-no-sink", func(t *testing.T) {
		startLogged(t, binary, projection, "dev --watch", shard).finish(true)
	})
	for name, opts := range map[string][]string{
		"projection":      {constructor + projection + ",shard"},
		"unknown":         {constructor + "other/typed,shard"},
		"case":            {constructor + typed + ",Shard"},
		"duplicate":       {shard, shard},
		"resource":        {constructor + typed + ",resource", shard},
		"off":             {shard, constructor + typed + ",off"},
		"before-field":    {shard, "--log-field=shard=7"},
		"after-field":     {"--log-field=shard=7", shard},
		"too-many-fields": append(flags[1:], "--log-field=oneMore=value"),
	} {
		t.Run("reject-"+name, func(t *testing.T) {
			a := startLogged(t, binary, projection, "dev --watch", append([]string{enable}, opts...)...)
			a.finish(true)
			checkClientJSON(t, a.output, `{"event":"failure"}`)
		})
	}
	for cmd, arg := range map[string]string{"operator": "dev --watch", "manager": "--controller=assignments,lab.example/v1,Person,dev,requests --watch --cache"} {
		t.Run("reject-"+cmd, func(t *testing.T) {
			a := startLogged(t, binary, cmd, arg, enable, shard)
			a.finish(true)
			checkClientJSON(t, a.output, `{"event":"failure"}`)
		})
	}
}
