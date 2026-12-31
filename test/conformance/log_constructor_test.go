package conformance

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Different registrations and the two stages of a typed controller may
// interleave records. Each attempt keeps its own ID, fields and key policy.
func TestLogConstructor(t *testing.T) {
	binary := clientBinary(t)
	const (
		enable = "--log-reconciles"
		flag   = "--log-constructor="
		reader = "--controller=reader,lab.example/v1,Person,dev,requests"
		group  = "/apis/lab.example/v1"
		tag    = "--log-field=region=north=1"
	)
	resource := func(group, kind string) object {
		return object{"region": "north=1", "controllerGroup": group, "controllerKind": kind}
	}
	type attempt struct {
		name            string
		fields          object
		message, result string
	}
	check := func(a *reconcileAPI, want map[string][]attempt) {
		t := a.t
		t.Helper()
		ids := map[string]bool{}
		active := map[string]string{}
		app := map[string]bool{}
		for line := range bytes.Lines(a.output) {
			var got object
			if !bytes.HasSuffix(line, []byte{'\n'}) || json.Unmarshal(line, &got) != nil {
				t.Fatal("expected newline-terminated JSON records")
			}
			controller, _ := got["controller"].(string)
			id, _ := got["reconcileID"].(string)
			if id == "" || len(want[controller]) == 0 {
				t.Fatalf("missing ID or unexpected controller %q", controller)
			}
			next := want[controller][0]
			ns := "dev"
			if next.name == "" {
				ns = ""
			}
			record := object{"controller": controller, "name": next.name, "namespace": ns, "fields": next.fields, "reconcileID": id, "event": got["event"]}
			switch got["event"] {
			case "start":
				if ids[id] || active[controller] != "" {
					t.Fatal("duplicate ID or overlapping attempt on one key")
				}
				ids[id], active[controller] = true, id
			case "application":
				if active[controller] != id || next.message == "" || app[id] {
					t.Fatal("unexpected application record")
				}
				record["message"] = next.message
				app[id] = true
			case "finish":
				elapsed, ok := got["elapsedNanos"].(float64)
				if active[controller] != id || app[id] != (next.message != "") || !ok || elapsed < 0 || elapsed > float64(15*time.Second) {
					t.Fatal("invalid or unmatched finish")
				}
				record["result"], record["terminal"], record["timedOut"], record["elapsedNanos"] = next.result, false, false, int64(elapsed)
				delete(active, controller)
				want[controller] = want[controller][1:]
			default:
				t.Fatal("unknown event")
			}
			expected, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			checkClientJSON(t, line, string(expected))
		}
		for controller, left := range want {
			if len(left) != 0 {
				t.Fatalf("%s missing %d complete attempts", controller, len(left))
			}
		}
	}
	t.Run("independent-shared-registrations", func(t *testing.T) {
		const both = reader + " --controller=quiet,lab.example/v1,Person,dev,requests --controller=plain,lab.example/v1,Person,dev,requests" + sharedFlags
		slot := loopback(t)
		addr := slot.Addr().String()
		slot.Close()
		a := startLogged(t, binary, "manager", both, flag+"quiet,off", tag, enable, flag+"reader,resource", metricsFlag+addr)
		for range 3 {
			a.discover(group, groupDiscovery, people)
		}
		a.expect("GET", people, nil).ok(personList("root"))
		w := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
		w.sendEvent("ADDED", ownerRoot("same"))
		x, y, z := a.get("same"), a.get("same"), a.get("same")
		x.reject(404)
		y.reject(404)
		z.reject(404)
		progress := queueProgress{adds: 1, taken: 1, done: 1}
		queueMetrics(t, addr, map[string]queueProgress{"reader": progress, "plain": progress, "quiet": progress})
		stopManager(a, syscall.SIGTERM, w)
		check(a, map[string][]attempt{
			"reader": {{"same", resource("lab.example", "Person"), "", "success"}},
			"plain":  {{"same", object{"region": "north=1"}, "", "success"}},
		})
	})
	tags := []string{enable, tag}
	fields := resource("core", "ConfigMap")
	for i := range 13 {
		key := "key" + strconv.Itoa(i)
		tags = append(tags, "--log-field="+key+"=value")
		fields[key] = "value"
	}
	t.Run("core-group-full-field-budget", func(t *testing.T) {
		a := startLogged(t, binary, "manager", "--controller=reader,v1,ConfigMap,dev,requests --cache", append(tags, flag+"reader,resource")...)
		a.discover("/api/v1", coreDiscovery, configsPath)
		a.expect("GET", configsPath, nil).ok(snapshot("root", indexedConfig("entry", "1")).response)
		a.get("entry").reject(404)
		a.finish(false)
		check(a, map[string][]attempt{"reader": {{"entry", fields, "", "success"}}})
	})
	for _, mode := range []string{"resource", "off"} {
		t.Run("operator-"+mode+"-retry", func(t *testing.T) {
			a := startLogged(t, binary, "operator", "dev --retry-base-ms=20 --max-attempts=2", tag, enable, flag+"greetings,"+mode)
			a.discover(group, greetingDiscovery, greetings)
			row := greeting("kai", "1", nil)
			row["private"] = privateLogValue
			a.expect("GET", greetings, nil).ok(greetingList("roots", row))
			operatorMutation(a, "PATCH", greetings+"/kai/status", object{"metadata": object{"resourceVersion": "1"}, "status": greetingStatus(3, "InvalidSpec")}).reject(409)
			a.get("kai").reject(404)
			a.finish(false)
			want := map[string][]attempt{}
			if mode == "resource" {
				f := resource("lab.example", "Greeting")
				want["greetings"] = []attempt{{"kai", f, "greeting-reconcile", "error"}, {"kai", f, "", "success"}}
			}
			check(a, want)
		})
	}
	for _, stage := range []string{"assignments", "assignments/typed"} {
		t.Run("typed-"+strings.ReplaceAll(stage, "/", "-"), func(t *testing.T) {
			slot := loopback(t)
			addr := slot.Addr().String()
			slot.Close()
			quiet := "assignments"
			f := resource("lab.example", "ShardAssignment")
			expected := attempt{"", f, "assignment-reconcile", "success"}
			if stage == "assignments" {
				quiet = "assignments/typed"
				expected = attempt{"visible", f, "", "success"}
			}
			a := startLogged(t, binary, "assignments", "dev --watch", flag+stage+",resource", metricsFlag+addr, enable, tag, flag+quiet+",off")
			a.discover(group, assignmentDiscovery, configsPath)
			a.expect("GET", assignmentPath, nil).ok(assignmentList("start"))
			w := a.scopedWatches(map[string]watchScope{"start": {assignmentPath, false}})["start"]
			w.sendEvent("ADDED", assignmentRoot("visible", "1", privateLogValue, int64(9223372036854775807)))
			a.discover("/api/v1", coreDiscovery, configsPath)
			a.get(privateLogValue).reject(404)
			progress := queueProgress{adds: 1, taken: 1, done: 1}
			queueMetrics(t, addr, map[string]queueProgress{"assignments": progress, "assignments/typed": progress})
			stopManager(a, syscall.SIGTERM, w)
			check(a, map[string][]attempt{stage: {expected}})
		})
	}
	t.Run("off-uses-no-field-budget", func(t *testing.T) {
		a := startLogged(t, binary, "manager", reader+" --cache", append(tags, flag+"reader,off", "--log-field=controllerGroup=x", "--log-field=controllerKind=y")...)
		a.discover(group, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("root", ownerRoot("quiet")))
		a.get("quiet").reject(404)
		a.finish(false)
		check(a, nil)
	})
	t.Run("reject-no-log-sink", func(t *testing.T) {
		startLogged(t, binary, "manager", reader+" --cache", flag+"reader,resource").finish(true)
	})
	for name, opts := range map[string][]string{
		"missing-target":  {flag + ",resource"},
		"missing-mode":    {flag + "reader"},
		"empty-mode":      {flag + "reader,"},
		"unknown":         {flag + "missing,resource"},
		"unknown-off":     {flag + "missing,off"},
		"unknown-mode":    {flag + "reader,default"},
		"case":            {flag + "reader,Resource"},
		"malformed":       {flag + "reader,resource,off"},
		"duplicate":       {flag + "reader,resource", flag + "reader,resource"},
		"conflicting":     {flag + "reader,off", flag + "reader,resource"},
		"non-typed":       {flag + "reader/typed,resource"},
		"group-collision": {flag + "reader,resource", "--log-field=controllerGroup=lab.example"},
		"kind-collision":  {"--log-field=controllerKind=Person", flag + "reader,resource"},
		"too-many-fields": append(tags[1:], flag+"reader,resource", "--log-field=over=value"),
	} {
		t.Run("reject-"+name, func(t *testing.T) {
			a := startLogged(t, binary, "manager", reader+" --cache", append([]string{enable}, opts...)...)
			a.finish(true)
			checkClientJSON(t, a.output, `{"event":"failure"}`)
		})
	}
}
