package main

import (
	"context"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Simulate the handoff from the election task to the signal-aware owner.
// Closing idle connections must not destroy the authenticated transport.
func TestElectionClientPostJoinRelease(t *testing.T) {
	dir := t.TempDir()
	cert, token := filepath.Join(dir, "ca"), filepath.Join(dir, "token")
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	seen := make(chan string, 4)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Error("wrong protocol")
		}
		seen <- r.Method + " " + r.URL.Path + " " + r.Header.Get("Authorization")
		if r.URL.Path == "/apis/"+leaseVersion {
			io.WriteString(w, `{"groupVersion":"coordination.k8s.io/v1","resources":[{"name":"leases","kind":"Lease","namespaced":true}]}`)
			return
		}
		io.WriteString(w, releaseRecord)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	check(os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0600))
	check(os.WriteFile(token, []byte("original"), 0600))
	e := LeaderElection{Namespace: "dev", ID: "lease", Identity: "self", ReleaseOnCancel: true,
		Config: &ElectionClientConfig{Endpoint: server.URL, CAFile: cert, TokenFile: token, HTTP2: true}}
	api, err := e.Config.open()
	check(err)
	check(e.discoverLease(t.Context(), api))
	api.http.CloseIdleConnections()
	check(os.WriteFile(token, []byte("rotated"), 0600))
	handoff := leaseRelease{election: e, api: api, until: time.Now().Add(time.Minute)}
	ctx, stop := context.WithCancel(t.Context())
	stop()
	handoff.onCancel(ctx, context.Canceled)
	for _, want := range []string{"GET /apis/" + leaseVersion + " Bearer original", "GET " + e.path() + "/lease Bearer rotated", "PATCH " + e.path() + "/lease Bearer rotated"} {
		select {
		case got := <-seen:
			if got != want {
				t.Errorf("unexpected request %q", got)
			}
		default:
			t.Errorf("missing request %q", want)
		}
	}
}

func TestElectionClientErrorsDoNotDiscloseCredentials(t *testing.T) {
	for _, cfg := range []ElectionClientConfig{
		{Endpoint: "8123", TokenFile: "secret"}, {Endpoint: "kubeconfig", Kubeconfig: Kubeconfig{Path: "secret"}},
		{Endpoint: "8123", HTTP2: true}, {Endpoint: "https://bad", CAFile: "secret"},
	} {
		if _, err := cfg.open(); !errors.Is(err, errElectionClient) || strings.Contains(err.Error(), "secret") {
			t.Fatalf("invalid client: %v", err)
		}
	}
	e := LeaderElection{Config: &ElectionClientConfig{}}
	err := e.clientError("request", &APIError{HTTPCode: 403, Message: "secret"})
	if strings.Contains(err.Error(), "secret") || !strings.Contains(err.Error(), "403") {
		t.Fatalf("unsafe error: %v", err)
	}
}
