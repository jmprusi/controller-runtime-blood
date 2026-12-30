package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os/exec"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientStatusJSON(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope     = personVersion + " Person --namespace=dev"
		named     = scope + " --name=kai"
		get       = "get " + named
		watch     = "watch " + scope
		flag      = " --status-json"
		discovery = "/apis/lab.example/v1"
		item      = people + "/kai"
		private   = "private-api-fixture"
		status    = `{"apiVersion":"v1","kind":"Status","status":"Failure",`
		invalid   = status + `"code":422,"reason":"Invalid","message":"Bad \"person\"\nagain","details":{"name":"kai","group":"lab.example","kind":"Person","uid":"uid-1","causes":[{"reason":"FieldValueRequired","field":"spec.message","message":"required é"},{"reason":"FieldValueInvalid","field":"spec.owner","message":"invalid"}]}}`
		conflict  = status + `"code":409,"reason":"Conflict","message":"Apply failed","details":{"causes":[{"reason":"FieldManagerConflict","field":".spec.message","message":"conflict with controller"}]}}`
		throttle  = status + `"code":429,"reason":"TooManyRequests","message":"try later","details":{"retryAfterSeconds":7}}`
		expired   = status + `"code":410,"reason":"Expired","message":"old cursor","details":{"retryAfterSeconds":2}}`
		fallback  = status + `"code":503,"message":"API request failed"}`
		metaError = status + `"code":429,"reason":"TooManyRequests","message":"metadata request failed","details":{"retryAfterSeconds":7}}`
	)
	// Keep stderr separate from any prior, successfully streamed watch output.
	// An API failure must produce one status document and no partial resource.
	type scenario struct {
		args, method, target, input string
		code                        int
		reply, stdout, stderr       string
	}
	run := func(t *testing.T, tc scenario) {
		t.Helper()
		var calls atomic.Int32
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 && r.Method == "GET" && r.RequestURI == discovery {
				if tc.target != discovery {
					io.WriteString(w, groupDiscovery)
					return
				}
			} else {
				want, err := url.ParseRequestURI(tc.target)
				if n != 2 || err != nil || r.Method != tc.method || r.URL.Path != want.Path || !reflect.DeepEqual(r.URL.Query(), want.Query()) {
					t.Errorf("unexpected request %d: %s %s", n, r.Method, r.URL)
					w.WriteHeader(400)
					return
				}
				if tc.input != "" {
					body, err := io.ReadAll(r.Body)
					if err != nil {
						t.Error(err)
					}
					checkClientJSON(t, body, tc.input)
				}
			}
			w.Header().Set("X-Untrusted", private)
			w.Header().Set("Retry-After", "19")
			w.WriteHeader(tc.code)
			io.WriteString(w, tc.reply)
		}))
		defer s.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
		defer cancel()
		args := append([]string{"client", strings.TrimPrefix(s.URL, "http://127.0.0.1:")}, strings.Fields(tc.args)...)
		cmd := exec.CommandContext(ctx, binary, args...)
		cmd.Stdin = strings.NewReader(tc.input)
		var out, diagnostic bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &diagnostic
		err := cmd.Run()
		if ctx.Err() != nil || cmd.ProcessState == nil || !cmd.ProcessState.Exited() || (err != nil) != (tc.stderr != "") {
			t.Fatalf("unexpected exit %v, stderr %q", err, diagnostic.String())
		}
		wantCalls := int32(2)
		if tc.target == discovery {
			wantCalls = 1
		}
		if calls.Load() != wantCalls {
			t.Fatalf("got %d calls, want %d", calls.Load(), wantCalls)
		}
		if strings.Contains(out.String(), private) || strings.Contains(diagnostic.String(), private) {
			t.Fatal("untrusted response fields leaked")
		}
		line := func(stream string, b *bytes.Buffer, want string) {
			t.Helper()
			if want == "" {
				if b.Len() != 0 {
					t.Fatalf("unexpected %s %q", stream, b.String())
				}
				return
			}
			if bytes.Count(b.Bytes(), []byte("\n")) != 1 || !strings.HasSuffix(b.String(), "\n") {
				t.Fatalf("expected one line on %s, got %q", stream, b.String())
			}
			checkClientJSON(t, b.Bytes(), want)
		}
		line("stdout", &out, tc.stdout)
		if tc.stderr == "plain" {
			if json.Valid(diagnostic.Bytes()) || !strings.Contains(diagnostic.String(), "422") || !strings.Contains(diagnostic.String(), "Invalid") {
				t.Fatalf("unexpected default diagnostic %q", diagnostic.String())
			}
		} else {
			line("stderr", &diagnostic, tc.stderr)
		}
	}
	errorEvent := func(s string) string { return `{"type":"ERROR","object":` + s + `}` + "\n" }
	secret := status + `"code":429,"reason":"TooManyRequests","message":"private-api-fixture","details":{"name":"private-api-fixture","retryAfterSeconds":7,"causes":[{"reason":"FieldValueInvalid","field":"spec.message","message":"private-api-fixture"}]}}`
	for name, tc := range map[string]scenario{
		"validation":           {"create " + scope + flag, "POST", people, person, 422, invalid, "", invalid},
		"apply-conflict":       {"apply " + named + " --field-manager=writer" + flag, "PATCH", item + "?fieldManager=writer", person, 409, conflict, "", conflict},
		"subresource":          {"patch " + named + flag + " --subresource=status", "PATCH", item + "/status", `{"status":{"ready":true}}`, 422, invalid, "", invalid},
		"discovery":            {get + flag, "GET", discovery, "", 429, throttle, "", throttle},
		"embedded":             {get + flag, "GET", item, "", 200, conflict, "", conflict},
		"watch":                {watch + flag, "GET", people + "?watch=true", "", 200, added + "\n" + errorEvent(expired), added, expired},
		"watch-http":           {watch + flag, "GET", people + "?watch=true", "", 429, throttle, "", throttle},
		"watch-code-absent":    {watch + flag, "GET", people + "?watch=true", "", 200, errorEvent(status + `"reason":"Rejected"}`), "", status + `"reason":"Rejected","code":200}`},
		"wire-code":            {get + flag, "GET", item, "", 400, `{"kind":"Status","reason":"CustomReason","message":"custom"}`, "", status + `"code":400,"reason":"CustomReason","message":"custom"}`},
		"embedded-code-absent": {get + flag, "GET", item, "", 200, status + `"reason":"Rejected"}`, "", status + `"code":200,"reason":"Rejected"}`},
		"metadata-get":         {get + flag + " --metadata-only", "GET", item, "", 429, secret, "", metaError},
		"metadata-discovery":   {get + flag + " --metadata-only", "GET", discovery, "", 429, secret, "", metaError},
		"metadata-watch":       {watch + " --metadata-only" + flag, "GET", people + "?watch=true", "", 200, errorEvent(secret), "", metaError},
		"metadata-unknown":     {get + flag + " --metadata-only", "GET", item, "", 429, strings.Replace(secret, "TooManyRequests", private, 1), "", strings.Replace(metaError, `"reason":"TooManyRequests",`, "", 1)},
		"success":              {get + flag, "GET", item, "", 200, stored, stored, ""},
		"default":              {get, "GET", item, "", 422, invalid, "", "plain"},
	} {
		t.Run(name, func(t *testing.T) { run(t, tc) })
	}
	for name, body := range map[string]string{
		"empty": "", "html": "<html>private-api-fixture</html>",
		"arbitrary":  `{"kind":"ConfigMap","message":"private-api-fixture","reason":"Forbidden","code":403}`,
		"version":    `{"apiVersion":"other/v1","kind":"Status","message":"private-api-fixture"}`,
		"success":    `{"kind":"Status","status":"Success","message":"private-api-fixture"}`,
		"wrong-code": status + `"code":"404","message":"private-api-fixture"}`,
		"duplicate":  status + `"message":"first","message":"private-api-fixture"}`,
		"details":    status + `"message":"private-api-fixture","details":{"causes":"invalid"}}`,
		"nested":     status + `"message":"private-api-fixture","details":{"causes":[{"field":7}]}}`,
	} {
		t.Run("fallback-"+name, func(t *testing.T) { run(t, scenario{get + flag, "GET", item, "", 503, body, "", fallback}) })
	}
	t.Run("allowlisted-fields-only", func(t *testing.T) {
		reply := strings.Replace(invalid, `"details":{`, `"metadata":{"name":"private-api-fixture"},"other":"private-api-fixture","details":{"extra":"private-api-fixture",`, 1)
		reply = strings.Replace(reply, `"causes":[{`, `"causes":[{"value":"private-api-fixture",`, 1)
		run(t, scenario{get + flag, "GET", item, "", 422, reply, "", invalid})
	})
	for mode, args := range map[string]string{"duplicate": get + flag + flag, "assigned": get + flag + "=true", "local": "get " + scope + flag} {
		t.Run("invalid-"+mode, func(t *testing.T) {
			a := startRuntime(t, binary, "client", args, false)
			a.finish(true)
			if json.Valid(a.output) {
				t.Fatal("local CLI failure was reported as API Status")
			}
		})
	}
}
