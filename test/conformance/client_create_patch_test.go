package conformance

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientCreateOrPatch(t *testing.T) {
	testClientCreateOrWrite(t, "create-or-patch", "PATCH")
}

func TestClientCreateOrUpdate(t *testing.T) {
	testClientCreateOrWrite(t, "create-or-update", "PUT")
}

type createWriteStep struct {
	method, path, body string
	code               int
	reply              string
}

func createWriteFixture(binary string) func(*testing.T, string, string, string, string, ...createWriteStep) {
	return func(t *testing.T, flags, input, want, diagnostic string, steps ...createWriteStep) {
		t.Helper()
		var count atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			i := int(count.Add(1)) - 1
			if i >= len(steps) || steps[i].method != r.Method || steps[i].path != r.RequestURI {
				t.Errorf("unexpected request %d: %s %s", i+1, r.Method, r.URL)
				w.WriteHeader(400)
				return
			}
			s := steps[i]
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
			}
			if s.body == "" {
				if len(body) > 0 {
					t.Errorf("unexpected %s body %s", r.Method, body)
				}
			} else {
				media := "application/json"
				if s.method == "PATCH" {
					media = "application/merge-patch+json"
				}
				if got := r.Header.Get("Content-Type"); got != media {
					t.Errorf("Content-Type %q, want %q", got, media)
				}
				checkClientJSON(t, body, s.body)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(s.code)
			io.WriteString(w, s.reply)
		}))
		defer server.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
		defer cancel()
		argv := append([]string{"client", strings.TrimPrefix(server.URL, "http://127.0.0.1:")}, strings.Fields(flags)...)
		cmd := exec.CommandContext(ctx, binary, argv...)
		cmd.Stdin = strings.NewReader(input)
		var stderr strings.Builder
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if ctx.Err() != nil || cmd.ProcessState == nil || !cmd.ProcessState.Exited() || (err != nil) != (want == "") {
			t.Fatalf("unexpected exit %v, stderr %q stdout %s", err, stderr.String(), out)
		}
		if int(count.Load()) != len(steps) {
			t.Fatalf("expected %d requests, got %d: %s", len(steps), count.Load(), stderr.String())
		}
		if want != "" {
			checkClientJSON(t, out, want)
		} else if len(out) != 0 {
			t.Fatalf("unexpected output %s", out)
		}
		if diagnostic != "" {
			checkClientJSON(t, []byte(stderr.String()), diagnostic)
		}
	}
}

// Both verbs read once and write at most once. PATCH sends a desired subset
// and a precondition. PUT must keep the entire unowned part of the live object.
func testClientCreateOrWrite(t *testing.T, verb, method string) {
	binary := clientBinary(t)
	args := verb + " lab.example/v1 Person --namespace=dev --name=kai"
	const (
		item          = people + "/kai"
		discriminator = `"apiVersion":"lab.example/v1","kind":"Person",`
		identity      = `"name":"kai","namespace":"dev"`
		meta          = identity + `,"uid":"uid-1","resourceVersion":"73"`
		fields        = `"spec":{"count":9007199254740993,"settings":{"mode":"ordered"},"items":[{"name":"first","value":null},null]}`
		labels        = `"labels":{"team":"blue"},"annotations":{"example.org/note":"é"}`
		intent        = `{"metadata":{` + labels + `},` + fields + `}`
		posted        = `{` + discriminator + `"metadata":{` + identity + `,` + labels + `},` + fields + `}`
		patched       = `{"metadata":{"resourceVersion":"73",` + labels + `},` + fields + `}`
		stored        = `{` + discriminator + `"metadata":{` + meta + `,` + labels + `,"ownerReferences":[{"apiVersion":"v1","kind":"ConfigMap","name":"site","uid":"parent","controller":true}]},` + fields + `,"status":{"healthy":true}}`
		missing       = `{"apiVersion":"v1","kind":"Status","status":"Failure","code":404,"reason":"NotFound"}`
		conflict      = `{"apiVersion":"v1","kind":"Status","status":"Failure","code":409,"reason":"Conflict","message":"please re-read"}`
	)
	type step = createWriteStep
	discovery := step{"GET", "/apis/lab.example/v1", "", 200, groupDiscovery}
	get := func(reply string) step { return step{"GET", item, "", 200, reply} }
	absent := step{"GET", item, "", 404, missing}
	create := step{"POST", people, posted, 201, stored}
	changed := strings.Replace(stored, `"73"`, `"74"`, 1)
	write := func(delta, full string, code int, reply string) step {
		if method == "PUT" {
			return step{method, item, full, code, reply}
		}
		return step{method, item, delta, code, reply}
	}
	update := write(patched, stored, 200, changed)
	result := func(op, obj string) string { return `{"operation":"` + op + `","object":` + obj + `}` }
	run := createWriteFixture(binary)

	t.Run("create", func(t *testing.T) { run(t, args, intent, result("created", stored), "", discovery, absent, create) })
	t.Run("cluster", func(t *testing.T) {
		const (
			bare  = `{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"dev","labels":{"tier":"test"}}}`
			saved = `{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"dev","labels":{"tier":"test"},"uid":"ns1","resourceVersion":"4"}}`
		)
		run(t, verb+" v1 Namespace --name=dev", `{"metadata":{"labels":{"tier":"test"}}}`, result("created", saved), "",
			step{"GET", "/api/v1", "", 200, coreDiscovery}, step{"GET", namespaces + "/dev", "", 404, ""}, step{"POST", namespaces, bare, 201, saved})
	})
	t.Run("unchanged", func(t *testing.T) {
		extra := strings.Replace(stored, `"mode":"ordered"`, `"mode":"ordered","keep":true`, 1)
		extra = strings.Replace(extra, `"team":"blue"`, `"team":"blue","other":"kept"`, 1)
		equivalent := strings.Replace(intent, "9007199254740993", "90071992547409930e-1", 1)
		run(t, args, equivalent, result("unchanged", extra), "", discovery, get(extra))
	})
	t.Run("terminating", func(t *testing.T) {
		old := strings.Replace(stored, meta, meta+`,"deletionTimestamp":"2026-02-01T10:00:00Z"`, 1)
		run(t, args, `{"spec":{"mode":"changed"}}`, result("terminating", old), "", discovery, get(old))
	})
	for name, old := range map[string]string{
		"large-number": strings.Replace(stored, "9007199254740993", "9007199254740992", 1),
		"label":        strings.Replace(stored, "blue", "red", 1),
		"atomic-array": strings.Replace(stored, `"name":"first"`, `"name":"first","x":1`, 1),
		"nested":       strings.Replace(stored, "ordered", "reversed", 1),
	} {
		t.Run(strings.ToLower(method)+"-"+name, func(t *testing.T) { run(t, args, intent, result("updated", changed), "", discovery, get(old), update) })
	}
	t.Run("clear-list", func(t *testing.T) {
		const empty = `{"spec":{"items":[]}}`
		cleared := strings.Replace(stored, `[{"name":"first","value":null},null]`, `[]`, 1)
		run(t, args, empty, result("updated", cleared), "", discovery, get(stored), write(`{"metadata":{"resourceVersion":"73"},"spec":{"items":[]}}`, cleared, 200, cleared))
	})
	t.Run("preserve-unowned-fields", func(t *testing.T) {
		const (
			// Both representations must preserve numbers exactly, even nested
			// inside objects and lists with no corresponding desired fields.
			live = `{` + discriminator + `"metadata":{` + meta + `,
				"generation":5,"finalizers":["example.org/cleanup"],
				"ownerReferences":[{"apiVersion":"v1","kind":"ConfigMap","name":"site","uid":"parent","controller":true}],
				"managedFields":[{"manager":"other","operation":"Update","apiVersion":"lab.example/v1","fieldsType":"FieldsV1","fieldsV1":{"f:spec":{}}}],
				"labels":{"team":"red","managed-by":"other"},"annotations":{"keep":"✎"}},
				"status":{"ready":false,"observedGeneration":4,"details":{"ids":[9007199254740993,null]}},
				"extension":{"nested":[{"ratio":1.234567890123456789e-9}],"unknown":null},
				"spec":{"settings":{"mode":"legacy","keep":null,"id":18446744073709551615},"items":[{"x":1,"extra":"remove"}]}}`
			want    = `"labels":{"team":"blue"},"annotations":{"example.org/note":"é"}`
			spec    = `"spec":{"settings":{"mode":"modern"},"items":[{"x":1},null]}`
			desired = `{"metadata":{` + want + `},` + spec + `}`
			delta   = `{"metadata":{"resourceVersion":"73",` + want + `},` + spec + `}`
		)
		full := strings.NewReplacer(
			`"red"`, `"blue"`, `"keep":"✎"`, `"keep":"✎","example.org/note":"é"`,
			`"legacy"`, `"modern"`, `[{"x":1,"extra":"remove"}]`, `[{"x":1},null]`,
		).Replace(live)
		ack := strings.NewReplacer(`"73"`, `"74"`, `"generation":5`, `"generation":6`, `"modern"`, `"admitted"`).Replace(full)
		run(t, args, desired, result("updated", ack), "", discovery, get(live), write(delta, full, 200, ack))
	})
	stale := get(strings.Replace(stored, "blue", "red", 1))
	for name, tc := range map[string]struct{ read, write step }{
		"create-conflict": {absent, step{"POST", people, posted, 409, conflict}},
		"update-conflict": {stale, write(patched, stored, 409, conflict)},
		"update-gone":     {stale, write(patched, stored, 404, missing)},
	} {
		t.Run(name, func(t *testing.T) {
			run(t, args+" --status-json", intent, "", tc.write.reply, discovery, tc.read, tc.write)
		})
	}
	for name, read := range map[string]step{
		"forbidden":         {"GET", item, "", 403, missing},
		"embedded":          get(missing),
		"contradictory":     {"GET", item, "", 404, conflict},
		"missing-uid":       get(strings.Replace(stored, `"uid":"uid-1",`, "", 1)),
		"missing-rv":        get(strings.Replace(stored, `"73"`, `""`, 1)),
		"foreign-namespace": get(strings.Replace(stored, `"dev"`, `"prod"`, 1)),
		"wrong-key":         get(strings.Replace(stored, `"kai"`, `"other"`, 1)),
		"kind":              get(strings.Replace(stored, `"Person"`, `"Other"`, 1)),
		"wrong-version":     get(strings.Replace(stored, `"lab.example/v1"`, `"lab.example/v2"`, 1)),
		"duplicate-field":   get(strings.Replace(stored, `"healthy":true`, `"healthy":true,"h\u0065althy":false`, 1)),
		"invalid-status":    {"GET", item, "", 404, `{"kind":"Status","apiVersion":"v1","status":"Success","code":404}`},
	} {
		t.Run("reject-read-"+name, func(t *testing.T) { run(t, args, intent, "", "", discovery, read) })
	}
	for name, bad := range map[string]string{
		"key":        strings.Replace(stored, `"kai"`, `"other"`, 1),
		"uid":        strings.Replace(stored, `"uid-1"`, `""`, 1),
		"revision":   strings.Replace(stored, `"73"`, `""`, 1),
		"wrong-kind": strings.Replace(stored, `"Person"`, `"Other"`, 1),
		"namespace":  strings.Replace(stored, `"dev"`, `"prod"`, 1),
		"not-object": `[]`,
		"status":     conflict,
	} {
		t.Run("reject-post-"+name, func(t *testing.T) {
			run(t, args, intent, "", "", discovery, absent, step{"POST", people, posted, 201, bad})
		})
		t.Run("reject-"+strings.ToLower(method)+"-"+name, func(t *testing.T) {
			run(t, args, intent, "", "", discovery, stale, write(patched, stored, 200, bad))
		})
	}
	t.Run("replacement", func(t *testing.T) {
		bad := strings.Replace(stored, "uid-1", "new-uid", 1)
		run(t, args, intent, "", "", discovery, stale, write(patched, stored, 200, bad))
	})
	for name, body := range map[string]string{
		"empty": "", "array": `[]`, "blank": `{}`, "nested": `{"spec":{"nested":{}}}`,
		"metadata": `{"metadata":{"labels":{}}}`, "null": `{"spec":{"k":null}}`,
		"name":   `{"metadata":{"name":"kai"},"spec":{"message":"x"}}`,
		"owners": `{"metadata":{"ownerReferences":[]}}`, "labels": `{"metadata":{"labels":{"x":1}}}`,
		"owner-case": `{"Metadata":{"name":"kai"}}`, "kind": `{"kind":"Person"}`,
		"version": `{"apiVersion":"lab.example/v1"}`, "status": `{"Status":{"ready":true}}`,
		"status-field": `{"spec":{"active":false},"status":{"ready":true}}`,
		"revision":     `{"metadata":{"resourceVersion":"73"},"spec":{"active":true}}`,
		"duplicate":    `{"spec":{"key":"a","k\u0065y":"b"}}`,
		"utf8":         "{\"spec\":{\"message\":\"\xff\"}}", "trailing": intent + `{}`,
	} {
		t.Run("invalid-"+name, func(t *testing.T) { run(t, args, body, "", "") })
	}
	for name, flags := range map[string]string{
		"no-name": strings.TrimSuffix(args, " --name=kai"), "wildcard": strings.Replace(args, "=dev", "=*", 1),
		"dry-run": args + " --dry-run", "field-manager": args + " --field-manager=writer",
		"subresource": args + " --subresource=status", "projection": args + " --metadata-only",
		"patch-type": args + " --patch-type=merge",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { run(t, flags, intent, "", "") })
	}
}
