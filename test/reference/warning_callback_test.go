package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
)

type callbackWarnings struct {
	Outer   []observedWarning `json:"outer"`
	Handler []observedWarning `json:"handler"`
	Nested  []observedWarning `json:"nested"`
}

type warningCallbackRun func(context.Context, string, []byte, callbackWarnings, func(string) error) error

func checkWarningCallback(t *testing.T, run warningCallbackRun) {
	t.Helper()
	for _, h2 := range []bool{false, true} {
		t.Run(fmt.Sprintf("http%d", map[bool]int{false: 1, true: 2}[h2]), func(t *testing.T) {
			page := func(name, next string) string {
				return fmt.Sprintf(`{"apiVersion":"v1","kind":"ConfigMapList","metadata":{"resourceVersion":"4","continue":%q},"items":[%s]}`, next, strings.Replace(warningIdentity, "demo", name, 1))
			}
			steps := []struct {
				path, query string
				status      int
				body        string
				fields      []string
			}{
				{warningRoot, "", 200, `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","namespaced":true,"kind":"ConfigMap"}]}`, []string{`299 - "discovery"`}},
				{warningObject, "", 200, warningIdentity, []string{`299 - "before"`}},
				{warningCollection, "limit=1", 200, page("demo", "more"), []string{`299 - "page"`}},
				{warningCollection, "continue=more&limit=1", 200, page("other", ""), []string{
					`199 example:80 "a, b", 299 - "twice"`, `299 - "twice", broken, 299 - "discarded"`, `299 - "=?utf-8?B?4piD?="`,
				}},
				{warningObject, "", 200, warningIdentity, []string{`299 - "nested", 299 - "nested"`}},
				{warningObject, "", 403, warningStatus, []string{`299 - "status"`}},
				{warningObject, "", 200, warningIdentity, []string{`299 - "after"`}},
			}
			want := callbackWarnings{
				Outer:   []observedWarning{{299, "-", "discovery"}, {299, "-", "before"}, {299, "-", "after"}},
				Handler: []observedWarning{{299, "-", "page"}, {199, "example:80", "a, b"}, {299, "-", "twice"}, {299, "-", "twice"}, {299, "-", "☃"}, {299, "-", "status"}},
				Nested:  []observedWarning{{299, "-", "nested"}, {299, "-", "nested"}},
			}
			var count atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := int(count.Add(1))
				if n > len(steps) {
					t.Error("unexpected extra request")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				s := steps[n-1]
				if r.Method != "GET" || r.URL.Path != s.path || r.URL.Query().Encode() != s.query || (r.ProtoMajor == 2) != h2 {
					t.Errorf("wrong method, path, query or HTTP version at request %d", n)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if h2 && r.Header.Get("Authorization") != "Bearer "+warningToken {
					t.Error("missing loopback credential")
				}
				if r.Header.Get("Warning") != "" {
					t.Error("warning reflected into request")
				}
				w.Header().Set("Content-Type", "application/json")
				for _, field := range s.fields {
					w.Header().Add("Warning", field)
				}
				w.WriteHeader(s.status)
				_, _ = io.WriteString(w, s.body)
			}))
			server.EnableHTTP2 = h2
			var ca []byte
			if h2 {
				ca = warningTLS(t, server)
			} else {
				server.Start()
			}
			defer server.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			// Only one value appears on each paused response. Even a capacity-one
			// asynchronous publisher would have enough space to continue to the next
			// request. Require the handler to have returned before that can happen.
			var held atomic.Int32
			release := func(phase string) error {
				index := held.Add(1)
				expected := int32(3)
				if index == 2 {
					expected = 6
				}
				if (index != 1 || phase != "page") && (index != 2 || phase != "status") {
					return errors.New("unexpected callback gate")
				}
				if count.Load() != expected {
					return fmt.Errorf("request advanced before %s gate", phase)
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(100 * time.Millisecond):
				}
				if count.Load() != expected {
					return fmt.Errorf("request advanced while %s callback was blocked", phase)
				}
				return nil
			}
			if err := run(ctx, server.URL, ca, want, release); err != nil {
				t.Fatalf("%v after %d requests", err, count.Load())
			}
			if held.Load() != 2 || int(count.Load()) != len(steps) {
				t.Fatalf("saw %d gates and %d requests", held.Load(), count.Load())
			}
		})
	}
}

// client-go executes the configured handler synchronously in Do. Record
// completion only after a gate is released, never on handler entry.
type warningCallbackRecorder struct {
	ctx     context.Context
	release func(string) error
	got     []observedWarning
	err     error
}

func (r *warningCallbackRecorder) HandleWarningHeaderWithContext(ctx context.Context, code int, agent, text string) {
	if ctx != r.ctx {
		r.err = errors.New("warning handler lost request context")
		return
	}
	if r.err != nil {
		return
	}
	if text == "page" || text == "status" {
		if r.err = r.release(text); r.err != nil {
			return
		}
	}
	r.got = append(r.got, observedWarning{code, agent, text})
}

func (r *warningCallbackRecorder) check(want []observedWarning) error {
	if r.err != nil {
		return r.err
	}
	if !slices.Equal(r.got, want) {
		return fmt.Errorf("callback order or content changed (%d completed, want %d)", len(r.got), len(want))
	}
	return nil
}

func TestWarningCallbackUpstream(t *testing.T) {
	checkWarningCallback(t, func(ctx context.Context, host string, ca []byte, want callbackWarnings, release func(string) error) error {
		outer := new(warningRecorder)
		handler := &warningCallbackRecorder{ctx: ctx, release: release}
		nested := &warningCallbackRecorder{ctx: ctx, release: release}
		cfg := &rest.Config{Host: host, APIPath: "/api", QPS: -1,
			Proxy:                     func(*http.Request) (*url.URL, error) { return nil, nil },
			ContentConfig:             rest.ContentConfig{GroupVersion: &schema.GroupVersion{Version: "v1"}, NegotiatedSerializer: scheme.Codecs.WithoutConversion()},
			WarningHandlerWithContext: outer,
		}
		if len(ca) > 0 {
			cfg.CAData = ca
			cfg.BearerToken = warningToken
		}
		api, err := rest.RESTClientFor(cfg)
		if err != nil {
			return err
		}
		defer api.Client.CloseIdleConnections()
		get := func(path string) *rest.Request { return api.Get().AbsPath(path).BackOffWithContext(nil).MaxRetries(0) }
		for _, path := range []string{warningRoot, warningObject} {
			if err := get(path).Do(ctx).Error(); err != nil {
				return err
			}
		}
		// Request-level overrides model scoped handlers on a direct client. No
		// explicit override is supplied to the requests outside the two scopes.
		for i, token := range []string{"", "more"} {
			req := get(warningCollection).Param("limit", "1").WarningHandlerWithContext(handler)
			if token != "" {
				req.Param("continue", token)
			}
			if err := req.Do(ctx).Error(); err != nil {
				return err
			}
			size := 1
			if i == 1 {
				size = len(want.Handler) - 1
			}
			if err := handler.check(want.Handler[:size]); err != nil {
				return err
			}
		}
		if err := get(warningObject).WarningHandlerWithContext(nested).Do(ctx).Error(); err != nil {
			return err
		}
		if err := nested.check(want.Nested); err != nil {
			return err
		}
		err = get(warningObject).WarningHandlerWithContext(handler).Do(ctx).Error()
		if !apierrors.IsForbidden(err) {
			return errors.New("expected forbidden status")
		}
		if err := handler.check(want.Handler); err != nil {
			return err
		}
		if err := get(warningObject).Do(ctx).Error(); err != nil {
			return err
		}
		if !slices.Equal(outer.got, want.Outer) {
			return errors.New("ambient warning handler not restored")
		}
		if err := nested.check(want.Nested); err != nil {
			return err
		}
		return handler.check(want.Handler)
	})
}
