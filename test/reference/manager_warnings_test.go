package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Run the exact loopback trace used by TestAPIWarningsUpstream. It includes
// informational headers, trailers, rejected and exhausted retries, and both
// accepted and rejected watch handshakes over HTTP/1 and HTTP/2.
func TestManagerAPIWarningsReference(t *testing.T) {
	checkAPIWarnings(t, func(ctx context.Context, host string, ca []byte, denied bool, want []observedWarning) error {
		cfg := connectionConfig{endpoint: strings.TrimPrefix(host, "http://127.0.0.1:")}
		if len(ca) > 0 {
			cfg.http2, cfg.caData, cfg.token = true, ca, warningToken
		}
		inbox := make(chan APIWarning, 64)
		b, err := bindManagerSource(ctx, cfg, Resource{"v1", "ConfigMap", "dev"}, nil, nil, 1, &apiWarningSink{inbox: inbox})
		if err != nil {
			return err
		}
		defer b.Close()
		b.api.watchRetries = 1
		for i, op := range []struct {
			method, path, body string
			failure            int
		}{
			{"GET", warningObject, "", 0},
			{"POST", warningCollection, warningIdentity, 0},
			{"PUT", warningObject, warningIdentity, 0},
			{"PATCH", warningObject, "{}", 0},
			{"GET", warningCollection + "?limit=1", "", 0},
			{"GET", warningCollection + "?continue=more&limit=1", "", 0},
			{"DELETE", warningObject, "", 0},
			{"GET", warningObject, "", 403},
			{"GET", warningObject, "", 429},
		} {
			_, err = b.api.call(ctx, op.method, op.path, "", []byte(op.body), nil)
			var status *APIError
			if op.failure == 0 && err != nil || op.failure != 0 && (!errors.As(err, &status) || status.HTTPCode != op.failure) {
				return fmt.Errorf("unexpected response for operation %d", i)
			}
		}
		_, err = b.api.call(ctx, "GET", warningCollection+"?watch=true", "", nil, func(r io.Reader) error {
			if len(inbox) != len(want) {
				return errors.New("warning not available at handshake")
			}
			_, err := io.Copy(io.Discard, r)
			return err
		})
		var status *APIError
		if denied && (!errors.As(err, &status) || status.HTTPCode != 403) || !denied && err != nil {
			return errors.New("unexpected watch status")
		}
		if len(inbox) != len(want) {
			return fmt.Errorf("got %d warnings, expected %d", len(inbox), len(want))
		}
		for i, w := range want {
			if observedWarning(<-inbox) != w {
				return fmt.Errorf("warning %d differs from client-go", i)
			}
		}
		return nil
	})
}

func TestManagerAPIWarningsViews(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case warningRoot:
			w.Header().Set("Warning", `190 - "discovery"`)
			io.WriteString(w, `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","namespaced":true,"kind":"ConfigMap"}]}`)
		case warningCollection:
			w.Header().Set("Warning", `191 - "list"`)
			io.WriteString(w, `{"apiVersion":"v1","kind":"ConfigMapList","metadata":{"resourceVersion":"4"},"items":[`+warningIdentity+`]}`)
		case warningObject:
			w.Header().Set("Warning", `192 - "read"`)
			io.WriteString(w, warningIdentity)
		default:
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	inbox, scoped := make(chan APIWarning, 8), make(chan APIWarning, 8)
	m := Manager{Endpoint: strings.TrimPrefix(server.URL, "http://127.0.0.1:"), APIWarnings: inbox}
	resource := Resource{"v1", "ConfigMap", "dev"}
	handler := func(ctx context.Context, _ Request, c *OperatorClient, _ *CacheReader) (reconcile.Result, error) {
		for _, view := range []*OperatorClient{c, c.WithWarnings(scoped), c.WithWarnings(nil), c} {
			if _, err := view.Get(ctx, resource, "demo"); err != nil {
				return reconcile.Result{}, err
			}
		}
		return reconcile.Result{}, nil
	}
	if err := m.Register("work", resource, Controller{Name: "work", Request: handler}); err != nil {
		t.Fatal(err)
	}
	if err := m.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	readCodes := func(c chan APIWarning) []int {
		var codes []int
		for len(c) > 0 {
			codes = append(codes, (<-c).Code)
		}
		return codes
	}
	if got := readCodes(inbox); !slices.Equal(got, []int{190, 191, 192, 192}) {
		t.Errorf("manager got codes %v", got)
	}
	if got := readCodes(scoped); !slices.Equal(got, []int{192}) {
		t.Errorf("scoped view got codes %v", got)
	}
}

func TestManagerAPIWarningsLimits(t *testing.T) {
	text := func(s string) string { return `299 - "` + s + `"` }
	agent := func(n int) string { return "199 " + strings.Repeat("x", n) + ` "ok"` }
	encoded := func(charset, s string) string {
		return text("=?" + charset + "?B?" + base64.StdEncoding.EncodeToString([]byte(s)) + "?=")
	}
	for _, sample := range []struct {
		name   string
		fields []string
		want   int
	}{
		{"count", []string{strings.Repeat(text("repeat")+", ", 17) + text("last")}, 16},
		{"budget", []string{strings.Repeat("x", 8192-len(text("ok"))), text("ok"), text("extra")}, 1},
		{"overspend", []string{strings.Repeat("x", 8193), text("extra")}, 0},
		{"agent", []string{agent(257) + ", " + agent(256)}, 1},
		{"unescaped", []string{text(strings.Repeat(`\"`, 2049))}, 0},
		{"unescaped-at-limit", []string{text(strings.Repeat(`\"`, 2048))}, 1},
		{"before-decode", []string{encoded("utf-8", strings.Repeat("a", 1600))}, 0},
		{"after-decode", []string{encoded("us-ascii", strings.Repeat("\xff", 683))}, 0},
	} {
		t.Run(sample.name, func(t *testing.T) {
			inbox := make(chan APIWarning, 32)
			sink := &apiWarningSink{inbox: inbox}
			sink.observe(&http.Response{StatusCode: 200, Header: http.Header{"Warning": sample.fields}})
			if len(inbox) != sample.want {
				t.Errorf("got %d warnings, want %d", len(inbox), sample.want)
			}
		})
	}
}

func TestManagerAPIWarningsPrivateAndNonblocking(t *testing.T) {
	resp := &http.Response{StatusCode: 403, Header: http.Header{"Warning": {`000 private "secret", 999 - "secret"`}}}
	records := make(chan any, 1)
	sink := &apiWarningSink{cli: records}
	sink.observe(resp)
	if len(records) != 1 {
		t.Fatal("missing log record")
	}
	if raw, err := json.Marshal(<-records); err != nil || string(raw) != `{"event":"api-warning","code":0}` {
		t.Fatal("unexpected warning record")
	}
	close(records)
	sink.observe(resp)
	c := make(chan APIWarning, 1)
	sink = &apiWarningSink{inbox: c}
	sink.observe(resp)
	if len(c) != 1 {
		t.Fatal("missing application warning")
	}
	if raw, err := json.Marshal(<-c); err != nil || string(raw) != `{"code":0}` {
		t.Fatal("untrusted warning contents must not be JSON logged by default")
	}
	close(c)
	sink.observe(resp)
}
