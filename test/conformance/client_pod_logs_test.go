package conformance

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestClientPodLogs(t *testing.T) {
	binary := clientBinary(t)
	const (
		args      = "logs v1 Pod --namespace=dev --name=api-1"
		path      = "/api/v1/namespaces/dev/pods/api-1/log"
		pod       = `{"name":"pods","kind":"Pod","namespaced":true,"verbs":["get"]}`
		sub       = `{"name":"pods/log","kind":"Pod","namespaced":true,"verbs":["get"]}`
		resources = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[` + sub + `,` + pod + `]}`
		secret    = "local.pod.logs.test"
		private   = "private-log-message"
		denied    = `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403,"message":"private-log-message","details":{"name":"private-log-message"}}`
	)
	cert, ca := clientChain(t, "127.0.0.1")
	type scenario struct {
		flags, query, media string
		first, body         string
		cancel              bool
		code                int
		discovery           bool
		diagnostic          string
	}
	run := func(t *testing.T, tc scenario) {
		t.Helper()
		token := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(token, []byte(secret), 0600); err != nil {
			t.Fatal(err)
		}
		var calls atomic.Int32
		printed := make(chan struct{})
		closed := make(chan struct{})
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			step := calls.Add(1)
			tokenValue := secret
			if step == 2 {
				tokenValue += "-next"
			}
			if r.Method != "GET" || r.ContentLength != 0 || r.Header.Get("Authorization") != "Bearer "+tokenValue {
				t.Errorf("unexpected method, body or credentials at step %d", step)
				w.WriteHeader(400)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if step == 1 && r.RequestURI == "/api/v1" {
				if !tc.discovery {
					if err := os.WriteFile(token, []byte(secret+"-next\n"), 0600); err != nil {
						t.Error(err)
					}
					io.WriteString(w, resources)
					return
				}
			} else {
				if step != 2 || r.URL.Path != path || r.URL.Query().Encode() != tc.query {
					t.Errorf("unexpected request %d %s, expected %s?%s", step, r.URL, path, tc.query)
					w.WriteHeader(400)
					return
				}
				// kube-apiserver negotiates the Status response first. Successful
				// log streams still carry text/plain regardless of that Accept.
				if r.Header.Get("Accept") != "application/json" {
					t.Errorf("logs Accept %q", r.Header.Get("Accept"))
				}
				if tc.code == http.StatusNoContent {
					// An unscheduled Pod has no log stream or media type.
					w.Header().Del("Content-Type")
					w.WriteHeader(tc.code)
					return
				}
				if tc.media != "" {
					w.Header().Set("Content-Type", tc.media)
				} else if tc.code == 0 {
					w.Header().Set("Content-Type", "text/plain")
				}
			}
			if tc.code != 0 {
				if tc.code == 307 {
					w.Header().Set("Location", "/unexpected")
				}
				w.WriteHeader(tc.code)
			}
			if tc.first != "" {
				io.WriteString(w, tc.first)
				w.(http.Flusher).Flush()
				select {
				case <-r.Context().Done():
					if !tc.cancel {
						t.Error("stream closed before client read")
					}
					close(closed)
					return
				case <-time.After(4 * time.Second):
					t.Error("log output buffered until EOF")
					return
				case <-printed:
				}
				if tc.cancel {
					select {
					case <-r.Context().Done():
						close(closed)
					case <-time.After(2 * time.Second):
						t.Error("signal left stream open")
					}
					return
				}
			}
			io.WriteString(w, tc.body)
		}))
		server.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
		server.StartTLS()
		defer server.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		cli := append([]string{"client", server.URL}, strings.Fields(args+" "+tc.flags)...)
		cmd := exec.CommandContext(ctx, binary, append(cli, ca, "--token-file="+token)...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		if tc.first != "" {
			// No newline or EOF. Read exactly this fragment before releasing
			// the server so even a short prefix must be streamed immediately.
			prefix := make([]byte, len(tc.first))
			_, err = io.ReadFull(stdout, prefix)
			if err != nil || string(prefix) != tc.first {
				t.Errorf("first log fragment changed or missing: %v", err)
			}
			close(printed)
			if tc.cancel {
				if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
					t.Error(err)
				}
			}
		}
		tail, err := io.ReadAll(io.LimitReader(stdout, int64(len(tc.body)+1)))
		if err != nil {
			t.Error(err)
		}
		err = cmd.Wait()
		if ctx.Err() != nil || cmd.ProcessState == nil {
			t.Fatal("logs command timed out or failed to start")
		}
		want := int32(2)
		if tc.discovery {
			want = 1
		}
		if calls.Load() != want {
			t.Fatalf("expected %d calls, got %d", want, calls.Load())
		}
		if strings.Contains(stderr.String(), secret) || bytes.Contains(tail, []byte(secret)) || strings.Contains(stderr.String(), private) {
			t.Fatal("sensitive diagnostic or bearer token disclosure")
		}
		if tc.cancel {
			select {
			case <-closed:
			case <-time.After(time.Second):
				t.Fatal("stream still connected after SIGTERM")
			}
			if len(tail) != 0 || err != nil || stderr.Len() != 0 {
				t.Fatalf("ungraceful exit after cancellation: %v %q", err, stderr.String())
			}
			return
		}
		if !cmd.ProcessState.Exited() || (err != nil) != (tc.diagnostic != "") {
			t.Fatalf("unexpected exit %v: %s", err, stderr.String())
		}
		if tc.diagnostic == "" {
			if string(tail) != tc.body || stderr.Len() != 0 {
				t.Fatalf("log content or stderr mismatch, got %d bytes want %d, stderr %q", len(tail), len(tc.body), stderr.String())
			}
			return
		}
		if len(tail) != 0 {
			t.Fatal("error written as log bytes")
		}
		if tc.diagnostic == "rejected" {
			return
		}
		if strings.HasPrefix(tc.diagnostic, "{") {
			checkClientJSON(t, stderr.Bytes(), tc.diagnostic)
		} else {
			for _, word := range strings.Fields(tc.diagnostic) {
				if !strings.Contains(stderr.String(), word) {
					t.Errorf("expected %q in %q", word, stderr.String())
				}
			}
		}
	}
	const (
		huge       = "9223372036854775807"
		apiFailure = `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403,"message":"access denied","details":{"name":"api-1"}}`
	)
	for name, tc := range map[string]scenario{
		"empty":              {},
		"unscheduled":        {code: http.StatusNoContent},
		"unscheduled-follow": {code: http.StatusNoContent, flags: "--follow", query: "follow=true"},
		"raw-binary":         {body: "\x00\xff\xfe\r\nnext\x00last", media: "text/plain; charset=utf-8"},
		"status-looking-log": {body: denied, flags: "--status-json"},
		"options":            {flags: "--previous --container=job-1 --tail-lines=11 --timestamps --since-seconds=30 --limit-bytes=250", query: "container=job-1&limitBytes=250&previous=true&sinceSeconds=30&tailLines=11&timestamps=true", body: "2026-03-16T08:23:15Z ok\n"},
		"zero-tail":          {flags: "--tail-lines=0", query: "tailLines=0"},
		"int64-boundary":     {flags: "--limit-bytes=" + huge + " --tail-lines=" + huge + " --since-seconds=" + huge, query: "limitBytes=" + huge + "&sinceSeconds=" + huge + "&tailLines=" + huge, body: "ok"},
		"follow":             {flags: "--follow --container=job-1", query: "container=job-1&follow=true", first: "\x00\xffpartial\xe2", body: "\x82\xac" + strings.Repeat("x\r\n\x00", 65536) + "end"},
		"cancel-follow":      {flags: "--follow", query: "follow=true", first: "waiting", cancel: true},
		"no-redirect":        {code: 307, media: "text/plain", body: private, diagnostic: "307"},
		"raw-error":          {code: 403, media: "text/plain", body: private, diagnostic: "403"},
		"raw-error-status":   {code: 503, media: "text/plain", flags: "--status-json", body: `{"message":"private-log-message","reason":"Forbidden"}`, diagnostic: `{"apiVersion":"v1","kind":"Status","status":"Failure","code":503,"message":"API request failed"}`},
		"malformed-error":    {code: 503, body: "{" + private, diagnostic: "503"},
		"api-error":          {code: 403, flags: "--status-json", body: apiFailure, diagnostic: apiFailure},
		"discovery-status":   {code: 403, discovery: true, flags: "--status-json", body: apiFailure, diagnostic: apiFailure},
		"embedded-failure":   {code: 200, flags: "--status-json", body: apiFailure, diagnostic: apiFailure},
		"unexpected-json":    {code: 200, body: `{"kind":"Pod","data":"private-log-message"}`, diagnostic: "rejected"},
		"unexpected-media":   {code: 200, media: "application/octet-stream", body: private, diagnostic: "rejected"},
	} {
		t.Run(name, func(t *testing.T) { run(t, tc) })
	}
	for name, sendHeaders := range map[string]bool{"awaiting-headers": false, "idle-stream": true} {
		t.Run("cancel-"+name, func(t *testing.T) {
			a := startRuntime(t, binary, "client", args+" --follow", true)
			a.discover("/api/v1", resources, path)
			r := a.expect("GET", path, url.Values{"follow": {"true"}})
			if sendHeaders {
				r.ResponseWriter.Header().Set("Content-Type", "text/plain")
				r.ResponseWriter.(http.Flusher).Flush()
			}
			// Let the client enter the blocked read with no log bytes available.
			select {
			case <-r.Context().Done():
				t.Fatal("idle stream disconnected before cancellation")
			case <-time.After(100 * time.Millisecond):
			}
			stopManager(a, syscall.SIGTERM, r)
			if len(a.output) != 0 {
				t.Fatal("cancellation wrote unexpected output")
			}
		})
	}
	for name, doc := range map[string]string{
		"missing-subresource": strings.Replace(resources, sub+",", "", 1),
		"missing-parent":      strings.Replace(resources, ","+pod, "", 1),
		"wrong-parent":        strings.Replace(resources, `"pods"`, `"other"`, 1),
		"duplicate-log":       strings.Replace(resources, sub, sub+","+sub, 1),
		"cluster-log":         strings.Replace(resources, `"namespaced":true`, `"namespaced":false`, 1),
		"wrong-kind":          strings.Replace(resources, `"kind":"Pod"`, `"kind":"Other"`, 1),
		"no-get":              strings.Replace(resources, `"verbs":["get"]`, `"verbs":["list"]`, 1),
		"absent-verbs":        strings.Replace(resources, `,"verbs":["get"]`, "", 1),
	} {
		t.Run("discover-"+name, func(t *testing.T) {
			a := startRuntime(t, binary, "client", args, false)
			a.discover("/api/v1", doc, path)
			a.finish(true)
		})
	}
	for name, bad := range map[string]string{
		"wrong-kind":        "logs v1 ConfigMap --namespace=dev --name=x",
		"wrong-version":     "logs other/v1 Pod --namespace=dev --name=x",
		"missing-namespace": "logs v1 Pod --name=x", "missing-name": "logs v1 Pod --namespace=dev",
		"unsafe-pod":        "logs v1 Pod --namespace=dev --name=app:1",
		"wildcard":          "logs v1 Pod --namespace=* --name=x",
		"subresource":       "get v1 Pod --namespace=dev --name=x --subresource=log",
		"container-on-get":  "get v1 Pod --namespace=dev --name=x --container=c",
		"invalid-container": args + " --container=bad.name", "empty-container": args + " --container=",
		"duplicate-container": args + " --container=c --container=c",
		"duplicate-previous":  args + " --previous --previous", "assigned": args + " --timestamps=true",
		"duplicate-follow": args + " --follow --follow", "subresource-flag": args + " --subresource=log",
		"projection": args + " --metadata-only", "selector": args + " --label-selector=x",
		"zero-since": args + " --since-seconds=0", "zero-limit": args + " --limit-bytes=0",
		"negative-tail": args + " --tail-lines=-1", "signed": args + " --limit-bytes=+5",
		"overflow": args + " --since-seconds=9223372036854775808", "decimal": args + " --tail-lines=1.2",
		"duplicate-number": args + " --limit-bytes=1 --limit-bytes=2",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "client", bad, false).finish(true) })
	}
}
