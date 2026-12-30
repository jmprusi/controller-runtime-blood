package conformance

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestClientOpenAPI(t *testing.T) {
	binary := clientBinary(t)
	const (
		core    = "/openapi/v3/api/v1"
		apps    = "/openapi/v3/apis/apps/v1"
		prefix  = "/clusters/dev"
		limit   = 8 << 20
		private = "private-schema-diagnostic"
		minimal = `{"openapi":"3.0.0","paths":{},"components":{"schemas":{}}}`
		schema  = " \n" + `{
  "openapi": "3.0.12",
  "info": {"title": "Kubernetes", "version":"v1"},
  "paths": {"/apis/apps/v1/deployments":{"get":{"responses":{"200":{"description":"OK"}}}}},
  "components":{"schemas":{"io.k8s.api.apps.v1.Deployment":{
    "type":"object","properties":{"spec":{"$ref":"#/components/schemas/Spec"}},
    "x-kubernetes-group-version-kind":[{"group":"apps","version":"v1","kind":"Deployment"}]},
    "Spec":{"type":"object","properties":{"replicas":{"type":"integer","maximum":9223372036854775807}}}}},
  "x-extension": [1.250e+09, null, false, "déjà vu", "\u0078"]
}` + "\r\n\t"
		failure = `{"apiVersion":"v1","kind":"Status","status":"Failure","code":403,"reason":"Forbidden","message":"not authorized"}`
	)
	type scenario struct {
		version, path, body    string
		code                   int
		media                  string
		gzip, kube, statusJSON bool
		rejected               bool
		status                 string
		diagnostic             string
	}
	run := func(t *testing.T, tc scenario) {
		t.Helper()
		if tc.code == 0 {
			tc.code = 200
		}
		if tc.version == "" {
			tc.version, tc.path = "v1", core
		}
		var stdout, stderr bytes.Buffer
		a := &reconcileAPI{}
		a.queueAPI = startScriptedOutput(t, binary, 15*time.Second, &stdout, &stderr, func(s *httptest.Server) ([]string, []string) {
			var args []string
			if tc.kube {
				const host = "api.example.test"
				cert, ca := clientChain(t, host)
				startProtocolServer(t, s, cert, "proxy")
				a.token = fixtureSecret + "-openapi"
				cfg := object{"apiVersion": "v1", "kind": "Config", "current-context": "dev",
					"contexts": []object{{"name": "dev", "context": object{"cluster": "api", "user": "demo"}}},
					"clusters": []object{{"name": "api", "cluster": object{"server": s.URL + prefix, "tls-server-name": host, "certificate-authority": strings.TrimPrefix(ca, "--ca-file=")}}},
					"users":    []object{{"name": "demo", "user": object{"token": a.token}}}}
				data, err := json.Marshal(cfg)
				if err != nil {
					t.Fatal(err)
				}
				path := filepath.Join(t.TempDir(), "kubeconfig")
				if err := os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
				args = []string{"client", "kubeconfig", "openapi", tc.version, "--http2", "--kubeconfig-server-options", "--kubeconfig=" + path}
			} else {
				s.Start()
				args = []string{"client", strings.TrimPrefix(s.URL, "http://127.0.0.1:"), "openapi", tc.version}
			}
			if tc.statusJSON {
				args = append(args, "--status-json")
			}
			return args, nil
		})
		// The schema URL is known from the group/version, with no discovery
		// round trip, index fetch, hash query or external reference fetch.
		path := tc.path
		if tc.kube {
			path = prefix + path
		}
		r := expectAccept(t, a.expect("GET", path, nil), "application/json")
		payload, err := io.ReadAll(io.LimitReader(r.Request.Body, 1))
		if r.RequestURI != path || len(r.Request.Header.Values("Accept")) != 1 || err != nil || len(payload) != 0 {
			t.Fatal("expected exactly one JSON GET on the literal schema URL")
		}
		if tc.media != "" {
			r.ResponseWriter.Header().Set("Content-Type", tc.media)
		}
		r.ResponseWriter.Header().Set("X-Untrusted", private)
		if tc.code == 307 {
			r.ResponseWriter.Header().Set("Location", core+"?redirect="+private)
		}
		if tc.code == 429 {
			r.ResponseWriter.Header().Set("Retry-After", "1")
		}
		if tc.gzip {
			r.ResponseWriter.Header().Set("Content-Encoding", "gzip")
		}
		r.WriteHeader(tc.code)
		if tc.gzip {
			z := gzip.NewWriter(r.ResponseWriter)
			if _, err := io.WriteString(z, tc.body); err != nil {
				t.Fatal(err)
			}
			if err := z.Close(); err != nil {
				t.Fatal(err)
			}
		} else if _, err := io.WriteString(r.ResponseWriter, tc.body); err != nil && !tc.rejected {
			t.Fatal(err)
		}
		close(r.done)
		a.finish(tc.rejected)
		for _, s := range []string{private, fixtureSecret} {
			if bytes.Contains(stdout.Bytes(), []byte(s)) || bytes.Contains(stderr.Bytes(), []byte(s)) {
				t.Fatal("diagnostic or credential disclosed")
			}
		}
		if !tc.rejected {
			// Preserve numeric spellings, unknown keywords, escapes and outer
			// whitespace, including a document with no terminating newline.
			if stderr.Len() != 0 || stdout.String() != tc.body {
				t.Fatalf("schema bytes changed: stdout %d, want %d, stderr %d", stdout.Len(), len(tc.body), stderr.Len())
			}
			return
		}
		if stdout.Len() != 0 || stderr.Len() == 0 {
			t.Fatal("failed schema fetch printed data or omitted its diagnostic")
		}
		if tc.status != "" {
			checkClientJSON(t, stderr.Bytes(), tc.status)
		} else if json.Valid(stderr.Bytes()) {
			t.Fatal("unexpected structured error")
		} else if !strings.Contains(stderr.String(), tc.diagnostic) {
			t.Fatalf("expected API diagnostic containing %q", tc.diagnostic)
		}
	}
	for name, tc := range map[string]scenario{
		"core":                       {body: minimal},
		"group":                      {version: "apps/v1", path: apps, body: schema},
		"custom-group":               {version: "lab.example/v1beta2", path: "/openapi/v3/apis/lab.example/v1beta2", body: schema, statusJSON: true},
		"gzip-h2-kubeconfig":         {version: "apps/v1", path: apps, body: schema, kube: true, gzip: true},
		"json-media-parameters":      {body: minimal, media: "application/json; charset=utf-8"},
		"valid-document-other-media": {body: minimal, media: "application/octet-stream"},
		"forbidden":                  {code: 403, body: failure, rejected: true, statusJSON: true, status: failure},
		"embedded":                   {body: failure, rejected: true, statusJSON: true, status: failure},
		// Status.message is public API error text. Additional metadata and
		// bodies that merely resemble a Status must stay private.
		"default-redaction":  {code: 403, body: strings.Replace(failure, `"kind":"Status"`, `"kind":"Status","metadata":{"name":"`+private+`"}`, 1), kube: true, rejected: true, diagnostic: "403 Forbidden"},
		"text-error":         {code: 403, body: private, media: "text/plain", rejected: true, diagnostic: "403"},
		"unstructured-error": {code: 403, body: `{"message":"` + private + `","reason":"` + private + `"}`, rejected: true, diagnostic: "403"},
		"throttle":           {code: 429, body: private, rejected: true, statusJSON: true, status: `{"apiVersion":"v1","kind":"Status","status":"Failure","code":429,"message":"API request failed"}`},
		"server":             {code: 503, body: minimal, rejected: true},
		"redirect":           {code: 307, body: private, rejected: true},
		"empty":              {code: 204, rejected: true},
	} {
		t.Run(name, func(t *testing.T) { run(t, tc) })
	}
	for name, bad := range map[string]string{
		"array": "[]", "null": "null", "syntax": "{" + private, "trailing": minimal + " {}",
		"swagger":            `{"swagger":"2.0","paths":{},"components":{"schemas":{}}}`,
		"number-version":     strings.Replace(minimal, `"3.0.0"`, "3.0", 1),
		"wrong-minor":        strings.Replace(minimal, "3.0.0", "3.1.0", 1),
		"short-version":      strings.Replace(minimal, "3.0.0", "3.0", 1),
		"leading-zero":       strings.Replace(minimal, "3.0.0", "3.0.01", 1),
		"suffix":             strings.Replace(minimal, "3.0.0", "3.0.1-beta", 1),
		"missing-paths":      strings.Replace(minimal, `"paths":{},`, "", 1),
		"paths-null":         strings.Replace(minimal, `"paths":{}`, `"paths":null`, 1),
		"missing-components": `{"openapi":"3.0.1","paths":{}}`,
		"components-array":   `{"openapi":"3.0.1","paths":{},"components":[]}`,
		"missing-schemas":    strings.Replace(minimal, `"schemas":{}`, "", 1),
		"schemas-array":      strings.Replace(minimal, `"schemas":{}`, `"schemas":[]`, 1),
		"duplicate":          strings.Replace(minimal, `"paths":{}`, `"paths":{},"paths":{}`, 1),
		"duplicate-escaped":  strings.Replace(minimal, `"schemas":{}`, `"schemas":{},"sch\u0065mas":{}`, 1),
		"duplicate-nested":   strings.Replace(minimal, `"paths":{}`, `"paths":{},"x":[{"id":"`+private+`","\u0069d":2}]`, 1),
		"utf8":               strings.Replace(schema, "déjà", "\xff", 1),
	} {
		t.Run("reject-"+name, func(t *testing.T) { run(t, scenario{body: bad, statusJSON: true, rejected: true}) })
	}
	for _, name := range []string{"at-limit", "over-limit", "gzip-over-limit"} {
		t.Run(name, func(t *testing.T) {
			padding := limit - len(minimal)
			over := name != "at-limit"
			if over {
				padding++
			}
			run(t, scenario{body: minimal + strings.Repeat(" ", padding), gzip: name == "gzip-over-limit", rejected: over})
		})
	}
	for name, args := range map[string]string{
		"missing": "", "core-v2": "v2", "no-group": "/v1", "no-version": "apps/",
		"two-slashes": "apps/v1/path", "segment": "../v1", "encoded": "apps/%76%31",
		"query": "apps/v1?foo", "group-case": "Apps/v1", "bad-label": "apps/v_1",
		"kind": "v1 Pod", "extra-arg": "apps/v1 other", "namespace": "v1 --namespace=dev",
		"name": "v1 --name=api", "projection": "v1 --metadata-only", "list": "v1 --limit=1",
		"resolve": "v1 --api-version=v1", "force": "v1 --force", "status-duplicate": "v1 --status-json --status-json",
		"status-value": "v1 --status-json=true", "unknown": "v1 --custom=1",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "client", "openapi "+args, false).finish(true) })
	}
}
