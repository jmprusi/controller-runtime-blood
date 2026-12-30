package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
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
