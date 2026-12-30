package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestWebhookMuxRegistration(t *testing.T) {
	var mux WebhookMux
	for _, r := range []webhookRoute{{"POST", "/check", "post"}, {"GET", "/check", "get"}, {"GET", "/v1/-._~", "get"}} {
		if err := mux.Register(r.method, r.path, r.name); err != nil {
			t.Fatal(err)
		}
		if got := mux.match(r.method, r.path); got.name != r.name || got.pattern != r.path || got.status != 0 {
			t.Fatalf("unexpected match %+v", got)
		}
	}
	for _, r := range []webhookRoute{
		{"GET", "/check", "other"}, {"get", "/get", "get"}, {"TRACE", "/put", "put"},
		{"POST", "/healthz", "app"}, {"GET", "/other", "x/y"}, {"GET", "/other", ""},
	} {
		if err := mux.Register(r.method, r.path, r.name); err == nil {
			t.Fatal("invalid route accepted")
		}
	}
	for _, path := range []string{"", "/", "check", "//check", "/a/..", "/a/./b", "/a/b/", "/a?b", "/a#b", "/%2f", "/a b", "/{name}", "/" + strings.Repeat("x", 256)} {
		if err := mux.Register("GET", path, "app"); err == nil {
			t.Fatal("invalid path accepted")
		}
	}
	if !slices.Equal(mux.Paths(), []string{"/check", "/v1/-._~"}) {
		t.Fatal("duplicate path or invalid registration changed metrics")
	}
	if mux.match("PUT", "/check").status != 405 {
		t.Fatal("unregistered method")
	}
	if mux.match("GET", "/CHECK").status != 404 {
		t.Fatal("path matching should be case sensitive")
	}
	for i := 3; i < 32; i++ {
		if err := mux.Register("POST", fmt.Sprintf("/app/%d", i), "post"); err != nil {
			t.Fatal(err)
		}
	}
	if err := mux.Register("GET", "/extra", "one"); err == nil {
		t.Fatal("registration limit")
	}
}

type webhookTestListener struct {
	net.Listener
	accepting chan struct{}
	closed    chan struct{}
}

func (l *webhookTestListener) Accept() (net.Conn, error) {
	select {
	case l.accepting <- struct{}{}:
	default:
	}
	<-l.closed
	return nil, net.ErrClosed
}

func (l *webhookTestListener) Close() error {
	select {
	case <-l.closed:
	default:
		close(l.closed)
	}
	return nil
}

func TestWebhookStartedLifecycle(t *testing.T) {
	var server WebhookServer
	if err := enableGreetingTools(&server); err != nil {
		t.Fatal(err)
	}
	probe := greetingHandler(server)
	check := func(want bool) {
		t.Helper()
		code, _ := probe(t.Context(), WebhookRequest{Route: "started"}, nil)
		if server.Started.IsStarted() != want || (server.Started.StartedChecker() == nil) != want || (code == 200) != want {
			t.Fatalf("unexpected started state, want %t", want)
		}
	}
	check(false)
	if err := server.ServeRequests(t.Context(), probe); err == nil {
		t.Fatal("missing TLS configuration")
	}
	check(false)
	listener := &webhookTestListener{accepting: make(chan struct{}, 1), closed: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- server.serveBoundWebhook(ctx, listener, &tls.Config{}, probe, nil, nil) }()
	select {
	case <-listener.accepting:
	case <-time.After(time.Second):
		t.Fatal("listener did not start")
	}
	check(true)
	cancel()
	select {
	case err := <-finished:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("listener did not stop")
	}
	check(false)
}

func TestWebhookMuxPatternOrder(t *testing.T) {
	const pattern = "/v1/{ns}/items/{item_id}"
	registrations := []webhookRoute{
		{"GET", pattern, "item"}, {"GET", "/v1/dev/items/{id}", "dev"},
		{"GET", "/v1/dev/items/default", "default"}, {"PATCH", pattern, "edit"},
	}
	for range 2 {
		slices.Reverse(registrations)
		var mux WebhookMux
		for _, route := range registrations {
			if err := mux.Register(route.method, route.path, route.name); err != nil {
				t.Fatal(err)
			}
		}
		for _, invalid := range []string{"/v1/{a}/items/{b}", "/v1/{n}/items/fixed", "/{n}/dev/items/{id}", "/a/{}", "/a/{1a}", "/a/{x.y}", "/a/name{x}", "/a/{x}/{x}", "/a/{a}/{b}/{c}/{d}/{e}/{f}/{g}/{h}/{i}"} {
			if err := mux.Register("GET", invalid, "bad"); err == nil {
				t.Errorf("accepted %q", invalid)
			}
		}
		for _, tc := range []webhookRoute{
			{"GET", "/v1/dev/items/default", "default"},
			{"HEAD", "/v1/dev/items/default", "default"},
			{"GET", "/v1/dev/items/a", "dev"},
			{"PATCH", "/v1/dev/items/default", "edit"},
			{"GET", "/v1/prod/items/row-1", "item"},
		} {
			if got := mux.match(tc.method, tc.path); got.status != 0 || got.name != tc.name {
				t.Fatalf("%v got %+v", tc, got)
			}
		}
		if got := mux.match("OPTIONS", "/v1/dev/items/default"); got.status != 405 || got.pattern != "/v1/dev/items/default" {
			t.Fatal(got)
		}
		req := WebhookRequest{Path: "/v1/prod/items/row-1", Pattern: pattern}
		if req.PathValue("ns") != "prod" || req.PathValue("item_id") != "row-1" || req.PathValue("id") != "" {
			t.Fatal("incorrect capture")
		}
		for _, invalid := range []string{"", "..", ".", "a/b", "%2f", "é", "{id}"} {
			if got := mux.match("GET", "/v1/dev/items/"+invalid); got.status != 404 || got.pattern != "" {
				t.Fatal(got)
			}
		}
	}
}

// Register the same patterns with the standard library, independently of
// the limited-path matcher's representation or conflict algorithm.
func bindStandardRoute(mux *http.ServeMux, route webhookRoute) (ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	pattern := route.path
	if route.method != "" {
		pattern = route.method + " " + pattern
	}
	mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Route", route.name)
		w.Header().Set("Tail", r.PathValue("tail"))
		w.Header().Set("Item", r.PathValue("item"))
	})
	return true
}

func TestWebhookMuxServeMuxParity(t *testing.T) {
	paths := []string{"/v1", "/v1/fixed", "/v1/{item}", "/v1/{tail...}", "/{item}/fixed", "/v1/{item}/fixed", "/v1/{item}/{tail...}", "/v1/files/{tail...}", "/v1/files/{item}", "/v1/{other...}"}
	methods := []string{"", "GET", "HEAD", "OPTIONS", "PROPFIND"}
	for _, a := range paths {
		for _, b := range paths {
			for _, x := range methods {
				for _, y := range methods {
					var mux WebhookMux
					standard := http.NewServeMux()
					for _, r := range []webhookRoute{{x, a, "a"}, {y, b, "b"}} {
						ok := bindStandardRoute(standard, r)
						if err := mux.Register(r.method, r.path, r.name); (err == nil) != ok {
							t.Fatalf("%s %s, %s %s conflict: standard accepted=%t registration=%v", x, a, y, b, ok, err)
						}
					}
				}
			}
		}
	}
	for _, reverse := range []bool{false, true} {
		routes := []webhookRoute{
			{"", "/v1/{tail...}", "fallback"},
			{"GET", "/v1/{tail...}", "get"},
			{"HEAD", "/v1/{item}", "head"},
			{"OPTIONS", "/v1/{tail...}", "options"},
			{"PROPFIND", "/v1/files/{tail...}", "propfind"},
			{"GET", "/v1/files/{tail...}", "files"},
			{"GET", "/v1/files/{item}", "item"},
		}
		if reverse {
			slices.Reverse(routes)
		}
		var mux WebhookMux
		standard := http.NewServeMux()
		for _, r := range routes {
			if !bindStandardRoute(standard, r) {
				t.Fatal(r)
			}
			if err := mux.Register(r.method, r.path, r.name); err != nil {
				t.Fatal(err)
			}
		}
		for _, path := range []string{"/v1/", "/v1/abc", "/v1/docs/a", "/v1/files/", "/v1/files/foo", "/v1/files/a/b/"} {
			for _, method := range []string{"GET", "HEAD", "POST", "OPTIONS", "PROPFIND", "X-SYNC"} {
				recorder := httptest.NewRecorder()
				standard.ServeHTTP(recorder, httptest.NewRequest(method, path+"?item=ignored", nil))
				match := mux.match(method, path)
				req := WebhookRequest{Path: path, Pattern: match.pattern}
				h := recorder.Header()
				if match.status != 0 || req.PathValue("tail...") != "" || h.Get("Route") != match.name || h.Get("Tail") != req.PathValue("tail") || h.Get("Item") != req.PathValue("item") {
					t.Fatalf("%s %s: got %+v standard %v", method, path, match, h)
				}
			}
		}
	}
}

func TestWebhookMuxRejectsUnsafeRemainders(t *testing.T) {
	var m WebhookMux
	for _, path := range []string{"/{all...}", "/v1/{bad...}/x", "/v1/{...}", "/v1/{a.b...}", "/v1/{a}/{a...}", "/v1/{tail....}", "/v1/{1...}"} {
		if m.Register("", path, "bad") == nil {
			t.Fatalf("accepted %q", path)
		}
	}
	for _, method := range []string{"TRACE", "CONNECT", "proxy", "1FOO", "A B", strings.Repeat("X", 33)} {
		if m.Register(method, "/v1/{path...}", "bad") == nil {
			t.Fatalf("accepted %q", method)
		}
	}
	if err := m.Register("", "/v1/{path...}", "endpoint"); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/v1", "/v1//", "/v1/../", "/v1/./x", "/v1/a%2Fb", "/v1/a//b", "/v1/a//b/"} {
		if match := m.match("GET", path); match.status != 404 || match.pattern != "" {
			t.Fatal(path, match)
		}
	}
}
