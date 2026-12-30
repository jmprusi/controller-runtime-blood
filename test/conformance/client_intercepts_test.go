package conformance

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Keep the four independent views of an intercepted operation separate.
// An empty discovery path means no I/O. Discovery without a target means
// the request was rejected after binding but before delegation.
type interceptedCall struct {
	args, stdin                 string
	discovery, resources        string
	method, target, media, wire string
	code                        int
	first, reply                string
	lines                       []string
	logs                        string
	fail                        bool
	diagnostic                  string
}

func (tc interceptedCall) run(t *testing.T, binary string) {
	t.Helper()
	var calls atomic.Int32
	printed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Accept") != "application/json" {
			t.Errorf("unexpected Accept %q", r.Header.Get("Accept"))
		}
		if n == 1 && r.Method == "GET" && r.RequestURI == tc.discovery && r.ContentLength == 0 {
			io.WriteString(w, tc.resources)
			return
		}
		target, err := url.ParseRequestURI(tc.target)
		if n != 2 || err != nil || r.Method != tc.method || r.URL.EscapedPath() != target.EscapedPath() || r.URL.Query().Encode() != target.Query().Encode() {
			t.Errorf("unexpected request %d %s %s", n, r.Method, r.URL)
			w.WriteHeader(400)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || r.Header.Get("Content-Type") != tc.media {
			t.Errorf("unexpected body or Content-Type %q: %v", r.Header.Get("Content-Type"), err)
		}
		if tc.wire != "" {
			checkClientJSON(t, body, tc.wire)
		} else if len(body) != 0 {
			t.Error("operation leaked its interception envelope")
		}
		if tc.logs != "" {
			w.Header().Set("Content-Type", "text/plain")
		}
		if tc.code != 0 {
			w.WriteHeader(tc.code)
		}
		if tc.first != "" {
			io.WriteString(w, tc.first)
			w.(http.Flusher).Flush()
			select {
			case <-printed:
			case <-r.Context().Done():
				t.Error("stream closed before first output")
				return
			case <-time.After(4 * time.Second):
				t.Error("stream buffered until EOF")
				return
			}
		}
		io.WriteString(w, tc.reply)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	args := append([]string{"client", strings.TrimPrefix(server.URL, "http://127.0.0.1:")}, strings.Fields(tc.args)...)
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Stdin = strings.NewReader(tc.stdin)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(out)
	var prefix []byte
	if tc.first != "" {
		if tc.logs != "" {
			prefix = make([]byte, len(tc.first))
			_, err = io.ReadFull(reader, prefix)
		} else {
			prefix, err = reader.ReadBytes('\n')
		}
		if err != nil {
			t.Errorf("first output: %v", err)
		}
		close(printed)
	}
	rest, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	stdout := append(prefix, rest...)
	err = cmd.Wait()
	wantCalls := int32(0)
	if tc.discovery != "" {
		wantCalls = 1
	}
	if tc.target != "" {
		wantCalls = 2
	}
	if got := calls.Load(); got != wantCalls {
		t.Errorf("got %d requests, want %d", got, wantCalls)
	}
	if bytes.Contains(stdout, []byte("private-fixture")) || strings.Contains(stderr.String(), "private-fixture") {
		t.Fatal("unredacted private field in CLI output")
	}
	if ctx.Err() != nil || cmd.ProcessState == nil || !cmd.ProcessState.Exited() || (err != nil) != tc.fail {
		t.Fatalf("exit %v, want failure %v, stderr %q", err, tc.fail, stderr.String())
	}
	if tc.diagnostic != "" {
		checkClientJSON(t, stderr.Bytes(), tc.diagnostic)
	} else if tc.fail != (stderr.Len() > 0) {
		t.Fatalf("unexpected stderr %q", stderr.String())
	} else if tc.fail && json.Valid(stderr.Bytes()) {
		t.Fatal("local transformation failure returned a structured API reply")
	}
	if tc.logs != "" {
		if string(stdout) != tc.logs {
			t.Errorf("log bytes %q, want %q", stdout, tc.logs)
		}
		return
	}
	for i, want := range tc.lines {
		line, tail, ok := bytes.Cut(stdout, []byte{'\n'})
		if !ok {
			t.Fatalf("missing JSON line %d", i+1)
		}
		checkClientJSON(t, line, want)
		stdout = tail
	}
	if len(stdout) != 0 {
		t.Errorf("unexpected trailing stdout %q", stdout)
	}
}

func TestClientIntercept(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope    = "lab.example/v1 Person --namespace=dev"
		named    = scope + " --name=kai"
		path     = people + "/kai"
		request  = " --intercept-request"
		response = " --intercept-response"
		both     = response + request
		jsonType = "application/json"
		patch    = "application/json-patch+json"
		merge    = "application/merge-patch+json"
		identity = `"apiVersion":"lab.example/v1","kind":"Person","metadata":{"name":"kai","namespace":"dev","uid":"person-kai","resourceVersion":"73","labels":{"tier":"test"}}`
		original = `{` + identity + `,"spec":{"data":"private-fixture","large":9007199254740993},"status":{"ready":false}}`
		edited   = `{` + identity + `,"spec":{"data":"sent","large":9007199254740993},"status":{"ready":false}}`
		view     = `{` + identity + `,"spec":{"data":"safe","large":9007199254740993},"status":{"ready":true}}`
		ops      = `[{"op":"replace","path":"/spec/message","value":"private-fixture"}]`
		replaced = `[{"op":"test","path":"/metadata/resourceVersion","value":"73"},
			{"op":"add","path":"/spec/items/-","value":{"n":9007199254740993,"other":[null,"é"]}},
			{"op":"copy","from":"/spec/a~1b","path":"/spec/a~0b"},
			{"op":"move","from":"/spec/old","path":"/spec/new"},
			{"op":"replace","path":"/spec/next","value":null},{"op":"remove","path":"/spec/stale"}]`
		denied      = `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","code":403,"message":"private-fixture","details":{"name":"kai","retryAfterSeconds":7}}`
		safe        = `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","code":403,"message":"[redacted]","details":{"name":"kai","retryAfterSeconds":7}}`
		scale       = "apps/v1 Deployment --namespace=dev --name=api --subresource=scale"
		scalePath   = deploymentPath + "/api/scale"
		autoscaling = `"apiVersion":"autoscaling/v1","kind":"Scale","metadata":{"name":"api","namespace":"dev","uid":"deployment","resourceVersion":"21"}`
		size        = `{` + autoscaling + `,"spec":{"replicas":1}}`
		larger      = `{` + autoscaling + `,"spec":{"replicas":3}}`
		seen        = `{` + autoscaling + `,"spec":{"replicas":3},"status":{"replicas":2}}`
		apps        = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"apps/v1","resources":[
			{"name":"deployments/scale","group":"autoscaling","version":"v1","kind":"Scale","namespaced":true,"verbs":["get","update","patch"]},
			{"name":"deployments","kind":"Deployment","namespaced":true}]}`
		core = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[
			{"name":"pods","kind":"Pod","namespaced":true,"verbs":["get"]},
			{"name":"pods/log","kind":"Pod","namespaced":true,"verbs":["get"]},
			{"name":"pods/eviction","group":"policy","version":"v1","kind":"Eviction","namespaced":true,"verbs":["create"]}]}`
		evict   = `{"apiVersion":"policy/v1","kind":"Eviction","metadata":{"namespace":"dev","name":"api"},"deleteOptions":{"gracePeriodSeconds":10}}`
		success = `{"apiVersion":"v1","kind":"Status","status":"Success"}`
	)
	run := func(t *testing.T, c interceptedCall) {
		t.Helper()
		if c.target != "" || c.discovery != "" {
			switch strings.Fields(c.args)[1] {
			case "apps/v1":
				c.discovery, c.resources = "/apis/apps/v1", apps
			case "v1":
				c.discovery, c.resources = "/api/v1", core
			default:
				c.discovery, c.resources = "/apis/lab.example/v1", groupDiscovery
			}
		}
		c.run(t, binary)
	}
	envelope := func(before, after, reply string) string {
		var fields []string
		if before != "" {
			fields = append(fields, `"request":`+before)
		}
		if after != "" {
			fields = append(fields, `"replacement":`+after)
		}
		if reply != "" {
			fields = append(fields, `"response":`+reply)
		}
		return "{" + strings.Join(fields, ",") + "}"
	}
	get := func(reply, result string) interceptedCall {
		return interceptedCall{args: "get " + named + response, stdin: envelope("", "", result), method: "GET", target: path, reply: reply}
	}
	t.Run("get", func(t *testing.T) {
		c := get(original, view)
		c.lines = []string{view}
		run(t, c)
	})
	t.Run("json-patch-and-reply", func(t *testing.T) {
		run(t, interceptedCall{args: "patch " + named + both + " --patch-type=json --dry-run --field-manager=a+b/c --field-validation=Strict",
			stdin: envelope(ops, replaced, view), method: "PATCH", target: path + "?fieldManager=a%2Bb%2Fc&dryRun=All&fieldValidation=Strict", media: patch, wire: replaced,
			reply: original, lines: []string{view}})
	})
	t.Run("response-only-write", func(t *testing.T) {
		run(t, interceptedCall{args: "update " + named + response, stdin: envelope(original, "", view), method: "PUT", target: path, media: jsonType, wire: original, reply: original, lines: []string{view}})
	})
	newEviction := strings.Replace(evict, ":10", ":0", 1)
	for name, row := range map[string]struct{ args, method, target, media, before, after, ack string }{
		"create":        {"create " + scope, "POST", people, jsonType, original, edited, edited},
		"update":        {"update " + named, "PUT", path, jsonType, original, edited, edited},
		"merge":         {"patch " + named, "PATCH", path, merge, `{"spec":{"stale":true}}`, `{"spec":{"stale":null}}`, edited},
		"strategic":     {"patch " + named + " --patch-type=strategic", "PATCH", path, "application/strategic-merge-patch+json", original, edited, edited},
		"apply":         {"apply " + named + " --field-manager=one --force", "PATCH", path + "?fieldManager=one&force=true", "application/apply-patch+yaml", original, edited, edited},
		"status-null":   {"patch " + named + " --subresource=status", "PATCH", path + "/status", merge, `{"status":{"ready":true}}`, `{"status":null}`, edited},
		"status-update": {"update " + named + " --subresource=status", "PUT", path + "/status", jsonType, edited, strings.Replace(edited, "false", "true", 1), edited},
		"scale-put":     {"update " + scale, "PUT", scalePath, jsonType, size, larger, seen},
		"scale-patch":   {"patch " + scale, "PATCH", scalePath, merge, `{"spec":{"replicas":1}}`, `{"spec":{"replicas":3}}`, seen},
		"scale-json":    {"patch " + scale + " --patch-type=json", "PATCH", scalePath, patch, ops, `[{"op":"replace","path":"/spec/replicas","value":3}]`, seen},
		"eviction":      {"create v1 Pod --namespace=dev --name=api --subresource=eviction", "POST", "/api/v1/namespaces/dev/pods/api/eviction", jsonType, evict, newEviction, success},
	} {
		t.Run(name, func(t *testing.T) {
			run(t, interceptedCall{args: row.args + request, stdin: envelope(row.before, row.after, ""), method: row.method, target: row.target, media: row.media, wire: row.after, reply: row.ack, lines: []string{row.ack}})
		})
	}
	t.Run("scale-response", func(t *testing.T) {
		run(t, interceptedCall{args: "get " + scale + response, stdin: envelope("", "", seen), method: "GET", target: scalePath, reply: size, lines: []string{seen}})
	})
	for mode, code := range map[string]int{"http": 403, "embedded": 200} {
		t.Run("status-"+mode, func(t *testing.T) {
			run(t, interceptedCall{args: "patch " + named + both + " --patch-type=json --status-json", stdin: envelope(ops, replaced, safe),
				method: "PATCH", target: path, media: patch, wire: replaced, code: code, reply: denied, fail: true, diagnostic: safe})
		})
	}

	// Envelope and CLI syntax errors must never start discovery.
	const edit = "patch " + named + request
	for name, invalid := range map[string]string{
		"missing-request":     `{"replacement":{}}`,
		"missing-replacement": `{"request":{}}`,
		"unknown":             `{"request":{},"replacement":{},"extra":{}}`,
		"extra-response":      envelope("{}", "{}", "{}"),
		"duplicate":           `{"request":{},"replacement":{},"replacem\u0065nt":{}}`,
		"nested-duplicate":    `{"request":{},"replacement":{"spec":{"n":1,"\u006e":2}}}`,
		"syntax":              `{"request":{},"replacement":{}`, "trailing": `{"request":{},"replacement":{}} {}`,
		"array": "[]", "null": "null",
	} {
		t.Run("envelope-"+name, func(t *testing.T) { run(t, interceptedCall{args: edit, stdin: invalid, fail: true}) })
	}
	t.Run("malformed-original-patch", func(t *testing.T) {
		run(t, interceptedCall{args: edit + " --patch-type=json", stdin: envelope(`[{"op":"add","path":"/spec/name"}]`, replaced, ""), fail: true})
	})
	for name, args := range map[string]string{
		"get-request": "get " + named + request, "list": "list " + scope + response, "delete": "delete " + named + response,
		"metadata": "get " + named + response + " --metadata-only", "duplicate": edit + request,
		"assigned": edit + "=true", "watch-response": "watch " + scope + response,
		"watch-metadata":   "watch " + scope + " --intercept-stream=redact --metadata-only",
		"stream-on-object": "get " + named + " --intercept-stream=redact",
		"stream-assigned":  "watch " + scope + " --intercept-stream=other",
		"duplicate-stream": "watch " + scope + " --intercept-stream=redact --intercept-stream=redact",
		"openapi":          "openapi v1" + response,
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			input := ""
			if strings.Contains(args, response) {
				input = envelope("", "", view)
			}
			if strings.Contains(args, request) {
				input = envelope(original, edited, "")
			}
			run(t, interceptedCall{args: args, stdin: input, fail: true})
		})
	}

	// Validate the replacement against the resolved subresource and the
	// original input. A rejection here permits discovery alone.
	for name, row := range map[string][3]string{
		"change-uid":            {edit, original, strings.Replace(edited, "person-kai", "other", 1)},
		"change-rv":             {edit, original, strings.Replace(edited, `"73"`, `"74"`, 1)},
		"change-label":          {edit, original, strings.Replace(edited, `"test"`, `"other"`, 1)},
		"ambiguous-type":        {edit, "{}", `{"Kind":"Person"}`},
		"ambiguous-identity":    {edit, original, strings.Replace(edited, `"uid"`, `"UID":"other","uid"`, 1)},
		"root-directive":        {edit + " --patch-type=strategic", "{}", `{"$patch":"replace"}`},
		"introduce-metadata":    {edit, "{}", `{"metadata":{"name":"kai"}}`},
		"introduce-kind":        {edit, "{}", `{"kind":"Person"}`},
		"change-parent-status":  {edit, original, view},
		"change-spec-on-status": {edit + " --subresource=status", original, edited},
		"wrong-scale-gvk":       {"update " + scale + request, size, strings.Replace(larger, "Scale", "Deployment", 1)},
		"invalid-array":         {edit + " --patch-type=json", ops, "{}"},
		"pointer":               {edit + " --patch-type=json", ops, `[{"op":"remove","path":"/a~2b"}]`},
		"move-descendant":       {edit + " --patch-type=json", ops, `[{"op":"move","from":"/a","path":"/a/b"}]`},
		"missing-value":         {edit + " --patch-type=json", ops, `[{"op":"test","path":"/a"}]`},
		"unsupported-op":        {edit + " --patch-type=json", ops, `[{"op":"append","path":"/a"}]`},
	} {
		t.Run("reject-request-"+name, func(t *testing.T) {
			run(t, interceptedCall{args: row[0], stdin: envelope(row[1], row[2], ""), discovery: "only", fail: true})
		})
	}
	for name, replacement := range map[string]string{
		"wrong-kind":       strings.Replace(view, `"Person"`, `"Pod"`, 1),
		"wrong-version":    strings.Replace(view, personVersion, "lab.example/v2", 1),
		"wrong-key":        strings.Replace(view, `"kai"`, `"other"`, 1),
		"wrong-namespace":  strings.Replace(view, `"dev"`, `"prod"`, 1),
		"changed-uid":      strings.Replace(view, "person-kai", "other", 1),
		"changed-rv":       strings.Replace(view, `"73"`, `"72"`, 1),
		"changed-label":    strings.Replace(view, `"test"`, `"other"`, 1),
		"success-to-error": safe,
	} {
		t.Run("reject-reply-"+name, func(t *testing.T) {
			// A rejected ACK happens after the server saw the write. It
			// must never be treated as permission to resend the mutation.
			run(t, interceptedCall{args: "update " + named + response, stdin: envelope(edited, "", replacement), method: "PUT", target: path, media: jsonType, wire: edited, reply: original, fail: true})
		})
	}
	t.Run("wrong-source-identity", func(t *testing.T) {
		bad := strings.Replace(view, `"kai"`, `"not-kai"`, 1)
		c := get(bad, bad)
		c.fail = true
		run(t, c)
	})
	for name, replacement := range map[string]string{
		"code": strings.Replace(safe, "403", "404", 1), "reason": strings.Replace(safe, "Forbidden", "NotFound", 1),
		"retry": strings.Replace(safe, ":7", ":8", 1), "status-to-success": view,
	} {
		t.Run("reject-error-"+name, func(t *testing.T) {
			c := get(denied, replacement)
			c.args += " --status-json"
			c.code, c.fail = 403, true
			run(t, c)
		})
	}
	t.Run("unstructured-error", func(t *testing.T) {
		c := get("private-fixture", safe)
		c.args += " --status-json"
		c.code, c.fail = 403, true
		run(t, c)
	})
	t.Run("duplicate-reply", func(t *testing.T) {
		c := get(strings.Replace(original, `"spec":`, `"spec":{},"sp\u0065c":`, 1), view)
		c.fail = true
		run(t, c)
	})
	t.Run("conflict", func(t *testing.T) {
		conflict := strings.NewReplacer("403", "409", "Forbidden", "Conflict")
		ack := conflict.Replace(safe)
		run(t, interceptedCall{args: "patch " + named + both + " --patch-type=json --status-json --api-max-retries=3",
			stdin: envelope(ops, replaced, ack), method: "PATCH", target: path, media: patch, wire: replaced,
			code: 409, reply: conflict.Replace(denied), fail: true, diagnostic: ack})
	})

	// Hold the next chunk until the first transformed record or raw log
	// fragment is visible on stdout. A terminal ERROR ends the stream.
	const (
		redact  = " --intercept-stream=redact"
		events  = "watch " + scope + redact + " --allow-watch-bookmarks --resource-version=rv+/= --status-json"
		target  = people + "?watch=true&allowWatchBookmarks=true&resourceVersion=rv%2B%2F%3D"
		data    = `{` + identity + `,"data":{"secret":{"nested":"private-fixture"},"n":9007199254740993},"status":{"ready":true}}`
		masked  = `{` + identity + `,"data":{"secret":"[redacted]","n":9007199254740993},"status":{"ready":true}}`
		logs    = "logs v1 Pod --name=api --namespace=dev" + redact
		logPath = "/api/v1/namespaces/dev/pods/api/log"
	)
	frame := func(action, obj string) string { return `{"type":"` + action + `","object":` + obj + "}\n" }
	t.Run("watch", func(t *testing.T) {
		run(t, interceptedCall{args: events, method: "GET", target: target,
			first: frame("ADDED", data), reply: frame("MODIFIED", edited) + bookmark + "\n" + frame("DELETED", data),
			lines: []string{frame("ADDED", masked), frame("MODIFIED", edited), bookmark, frame("DELETED", masked)}})
	})
	t.Run("watch-error", func(t *testing.T) {
		run(t, interceptedCall{args: events, method: "GET", target: target, first: frame("ADDED", data),
			reply: frame("ERROR", denied) + frame("MODIFIED", edited), lines: []string{frame("ADDED", masked)}, fail: true, diagnostic: safe})
	})
	// A second spelling of an envelope key must never change which
	// object a decoder visits or let a data event bypass the redactor.
	for name, extra := range map[string]string{
		"object": `"Object":` + edited,
		"type":   `"Type":"BOOKMARK"`,
	} {
		t.Run("reject-ambiguous-"+name, func(t *testing.T) {
			bad := `{"type":"ADDED","object":` + data + "," + extra + "}"
			run(t, interceptedCall{args: events, method: "GET", target: target, reply: bad, fail: true})
		})
	}
	for name, bad := range map[string]string{
		"wrong-kind":      strings.Replace(data, `"Person"`, `"Other"`, 1),
		"wrong-namespace": strings.Replace(data, `"dev"`, `"prod"`, 1),
		"missing-uid":     strings.Replace(data, `"uid":"person-kai",`, "", 1),
		"empty-uid":       strings.Replace(data, `"person-kai"`, `""`, 1),
		"missing-rv":      strings.Replace(data, `"resourceVersion":"73",`, "", 1),
		"duplicate":       `{` + identity + `,"data":{"secret":0,"secr\u0065t":"private-fixture"}}`,
		"null-data":       `{` + identity + `,"data":null}`,
	} {
		t.Run("reject-stream-"+name, func(t *testing.T) {
			run(t, interceptedCall{args: events, method: "GET", target: target,
				first: frame("ADDED", data), reply: frame("MODIFIED", bad) + frame("DELETED", data),
				lines: []string{frame("ADDED", masked)}, fail: true})
		})
	}
	t.Run("logs-follow", func(t *testing.T) {
		run(t, interceptedCall{args: logs + " --follow --container=job", method: "GET", target: logPath + "?follow=true&container=job",
			first: "a\x00\xff", reply: "\r\né\nabc\r", logs: "***\r\n**\n***\r"})
	})
	for name, row := range map[string][2]string{"watch": {events, target}, "logs": {logs + " --status-json", logPath}} {
		t.Run(name+"-denied", func(t *testing.T) {
			run(t, interceptedCall{args: row[0], method: "GET", target: row[1], code: 403, reply: denied, fail: true, diagnostic: safe})
		})
	}
}
