package conformance

import (
	"strings"
	"testing"
)

func TestClientCreateOrPatchStatus(t *testing.T) {
	run := createWriteFixture(clientBinary(t))
	type step = createWriteStep
	const (
		args       = "create-or-patch lab.example/v1 Person --namespace=dev --name=kai --with-status"
		item       = people + "/kai"
		statusPath = item + "/status"
		identity   = `"apiVersion":"lab.example/v1","kind":"Person","metadata":{"name":"kai","namespace":"dev"`
		start      = `{` + identity + `,"uid":"uid-1","resourceVersion":"73"},"spec":{"mode":"old","keep":true}`
		current    = start + `,"status":{"ready":false,"observedGeneration":9,"details":{"drop":42,"huge":9007199254740993,"other":"keep"},"messages":[null,"old"]}}`
		main       = `"spec":{"mode":"new"}`
		status     = `"status":{"ready":true}`
		combined   = `{` + main + `,` + status + `}`
		only       = `{` + status + `}`
		getMissing = `{"apiVersion":"v1","kind":"Status","status":"Failure","code":404,"reason":"NotFound"}`
		conflict   = `{"apiVersion":"v1","kind":"Status","status":"Failure","code":409,"reason":"Conflict"}`
	)
	discovery := step{"GET", "/apis/lab.example/v1", "", 200, groupDiscovery}
	unsupported := discovery
	unsupported.reply = strings.Replace(groupDiscovery, `"people/status"`, `"people/other"`, 1)
	read := func(body string) step { return step{"GET", item, "", 200, body} }
	missing := step{"GET", item, "", 404, getMissing}
	result := func(op, obj string) string { return `{"operation":"` + op + `","object":` + obj + `}` }
	write := func(path, rv, body string, code int, reply string) step {
		return step{"PATCH", path, `{"metadata":{"resourceVersion":"` + rv + `"},` + body + `}`, code, reply}
	}
	updated := strings.NewReplacer(`"73"`, `"74"`, `"mode":"old"`, `"mode":"new"`).Replace(current)
	ack := strings.Replace(updated, `"ready":false`, `"ready":true`, 1)
	done := strings.Replace(ack, `"74"`, `"75"`, 1)
	patch := write(item, "73", main, 200, updated)
	t.Run("create", func(t *testing.T) {
		const posted = `{` + identity + `},` + main + `}`
		created := strings.Replace(start+`}`, `"old"`, `"new"`, 1)
		run(t, args, combined, result("created", created), "", unsupported, missing, step{"POST", people, posted, 201, created})
	})
	t.Run("status-only-missing", func(t *testing.T) {
		run(t, args, only, "", "", discovery, missing)
	})
	t.Run("main-only", func(t *testing.T) {
		run(t, args, `{`+main+`}`, result("updated", updated), "", unsupported, read(current), patch)
	})
	t.Run("two-conditional-writes", func(t *testing.T) {
		run(t, args, combined, result("updatedStatus", done), "", discovery, read(current), patch, write(statusPath, "74", status, 200, done))
	})
	t.Run("admission-satisfied-status", func(t *testing.T) {
		run(t, args, combined, result("updated", ack), "", discovery, read(current), write(item, "73", main, 200, ack))
	})
	t.Run("admission-changed-status", func(t *testing.T) {
		// The initial object already matched the requested status. Compare
		// again with the main PATCH reply, including its newer precondition.
		initial := strings.Replace(current, `"ready":false`, `"ready":true`, 1)
		run(t, args, combined, result("updatedStatus", done), "", discovery, read(initial), patch, write(statusPath, "74", status, 200, done))
	})
	t.Run("status-only", func(t *testing.T) {
		run(t, args, combined, result("updatedStatusOnly", done), "", discovery, read(updated), write(statusPath, "74", status, 200, done))
	})
	t.Run("subset-array-and-removal", func(t *testing.T) {
		const input = `{"status":{"ready":false,"details":{"drop":null,"missing":null,"huge":9007199254740993},"messages":[null,{"text":"new"}]}}`
		const delta = `"status":{"details":{"drop":null},"messages":[null,{"text":"new"}]}`
		stored := strings.NewReplacer(`"drop":42,`, ``, `[null,"old"]`, `[null,{"text":"new"}]`, `"73"`, `"76"`).Replace(current)
		run(t, args, input, result("updatedStatusOnly", stored), "", discovery, read(current), write(statusPath, "73", delta, 200, stored))
	})
	t.Run("equivalent-subset", func(t *testing.T) {
		const input = `{"status":{"ready":false,"details":{"extra":null,"huge":90071992547409930e-1},"messages":[null,"old"]}}`
		run(t, args, input, result("unchanged", current), "", unsupported, read(current))
	})
	t.Run("clear-status", func(t *testing.T) {
		cleared := strings.Replace(start+`}`, `"73"`, `"88"`, 1)
		run(t, args, `{"status":null}`, result("updatedStatusOnly", cleared), "", discovery, read(current), write(statusPath, "73", `"status":null`, 200, cleared))
	})
	for mode, body := range map[string]string{"absent": start + `}`, "null": start + `,"status":null}`} {
		t.Run("already-clear-"+mode, func(t *testing.T) {
			run(t, args, `{"status":null}`, result("unchanged", body), "", unsupported, read(body))
		})
	}
	for name, resource := range map[string]string{
		"missing":     unsupported.reply,
		"wrong-scope": strings.Replace(groupDiscovery, `"namespaced":true`, `"namespaced":false`, 1),
		"wrong-verb":  strings.Replace(groupDiscovery, `"people/status"`, `"people/status","verbs":["get","update"]`, 1),
	} {
		t.Run("capability-"+name, func(t *testing.T) {
			d := discovery
			d.reply = resource
			run(t, args, combined, "", "", d, read(current))
		})
	}
	for name, live := range map[string]string{
		"read":     current,
		"main-ack": updated,
	} {
		t.Run("terminating-"+name, func(t *testing.T) {
			deleting := strings.Replace(live, `"uid":"uid-1"`, `"uid":"uid-1","deletionTimestamp":"2026-02-01T10:00:00Z"`, 1)
			if name == "read" {
				run(t, args, combined, result("terminating", deleting), "", discovery, read(deleting))
			} else {
				run(t, args, combined, result("terminating", deleting), "", discovery, read(current), write(item, "73", main, 200, deleting))
			}
		})
	}
	for name, response := range map[string]string{
		"wrong-name":  strings.Replace(done, `"kai"`, `"other"`, 1),
		"wrong-ns":    strings.Replace(done, `"dev"`, `"prod"`, 1),
		"replacement": strings.Replace(done, `"uid-1"`, `"uid-2"`, 1),
		"wrong-gvk":   strings.Replace(done, `"Person"`, `"Other"`, 1),
		"missing-rv":  strings.Replace(done, `"75"`, `""`, 1),
	} {
		t.Run("reject-status-ack-"+name, func(t *testing.T) {
			run(t, args, combined, "", "", discovery, read(current), patch, write(statusPath, "74", status, 200, response))
		})
	}
	t.Run("reject-main-replacement", func(t *testing.T) {
		run(t, args, combined, "", "", discovery, read(current), write(item, "73", main, 200, strings.Replace(updated, `"uid-1"`, `"other"`, 1)))
	})
	for name, body := range map[string]string{"array": "[]", "scalar": "false"} {
		t.Run("invalid-live-"+name, func(t *testing.T) { run(t, args, combined, "", "", discovery, read(start+`,"status":`+body+`}`)) })
	}
	t.Run("conflict-main", func(t *testing.T) {
		run(t, args+" --status-json", combined, "", conflict, discovery, read(current), write(item, "73", main, 409, conflict))
	})
	t.Run("conflict-status", func(t *testing.T) {
		run(t, args+" --status-json", combined, "", conflict, discovery, read(current), patch, write(statusPath, "74", status, 409, conflict))
	})
	for name, body := range map[string]string{
		"empty": `{"status":{}}`, "nested-empty": `{"status":{"details":{}}}`,
		"array": `{"status":[]}`, "scalar": `{"status":false}`, "alias": `{"Status":{"ready":true}}`,
		"duplicate": `{"status":{"x":1,"x":null}}`, "main-null": `{"spec":{"remove":null},"status":null}`,
	} {
		t.Run("invalid-"+name, func(t *testing.T) { run(t, args, body, "", "") })
	}
	for name, flags := range map[string]string{
		"assigned": args + "=true", "duplicate": args + " --with-status",
		"update":      strings.Replace(args, "create-or-patch", "create-or-update", 1),
		"plain-patch": strings.Replace(args, "create-or-patch", "patch", 1),
		"subresource": args + " --subresource=status",
	} {
		t.Run("flag-"+name, func(t *testing.T) { run(t, flags, combined, "", "") })
	}
}
