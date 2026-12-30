package main

import (
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestClusterArgsExplicit(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	for _, args := range [][]string{nil, {"reconcile"}, {"client", "https://example.test"}, {"8000", "in-cluster"}} {
		if got, err := clusterArgs(args); err != nil || !slices.Equal(got, args) {
			t.Fatalf("unexpected expansion of %v: %v, %v", args, got, err)
		}
	}
	t.Setenv("KUBERNETES_SERVICE_PORT", "0443")
	for _, tc := range []struct{ command, host, authority string }{
		{"client", "10.0.0.1", "10.0.0.1:443"},
		{"operator", "kubernetes.default.svc", "kubernetes.default.svc:443"},
		{"manager", "fd00::1", "[fd00::1]:443"},
		{"reconcile", "[fd00::1]", "[fd00::1]:443"},
	} {
		t.Setenv("KUBERNETES_SERVICE_HOST", tc.host)
		got, err := clusterArgs([]string{tc.command, "in-cluster", "v1", "Pod", "--service-account-dir=/fixture/", "--namespace=dev"})
		want := []string{tc.command, "https://" + tc.authority, "v1", "Pod", "--namespace=dev", "--ca-file=/fixture/ca.crt", "--token-file=/fixture/token"}
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("expanding %s: got %v, %v", tc.command, got, err)
		}
	}
	// Expansion is pure argument handling and never opens a default credential.
	got, err := clusterArgs([]string{"client", "in-cluster"})
	if err != nil || !slices.Equal(got[2:], []string{"--ca-file=" + serviceAccountDir + "/ca.crt", "--token-file=" + serviceAccountDir + "/token"}) {
		t.Fatalf("default paths: got %v, %v", got, err)
	}
}

func TestClusterArgsRejectInvalid(t *testing.T) {
	args := []string{"manager", "in-cluster"}
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")
	for _, host := range []string{
		"", " ", "https://example.test", "x:8443", "x@host", "x#y", "x?y", "x%2fy",
		"foo..bar", "_foo", "-x", "x-", "a.123", "127.0.0.999", "0127.0.0.1", "0x7f000001", "127.0x1",
		"[]", "[127.0.0.1]", "[::1", "::1]", "fe80::1%lo0", "[::1]:443", strings.Repeat("x", 64),
	} {
		t.Setenv("KUBERNETES_SERVICE_HOST", host)
		if _, err := clusterArgs(args); err == nil {
			t.Errorf("accepted host %q", host)
		}
	}
	t.Setenv("KUBERNETES_SERVICE_HOST", "127.0.0.1")
	for _, port := range []string{"", "0", "65536", "443 ", "+443", "443/path"} {
		t.Setenv("KUBERNETES_SERVICE_PORT", port)
		if _, err := clusterArgs(args); err == nil {
			t.Errorf("accepted port %q", port)
		}
	}
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")
	for _, flags := range [][]string{{"--service-account-dir"}, {"--service-account-dir="}, {"--service-account-dir=a", "--service-account-dir=b"}, {"--service-account-dir=ab\ncd"}, {"--ca-file="}, {"--token-file=x"}} {
		if _, err := clusterArgs(append(args, flags...)); err == nil {
			t.Errorf("accepted flags %v", flags)
		}
	}
}

func TestTokenFileRefresh(t *testing.T) {
	seen := make(chan string, 8)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Get("Authorization")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	dir := t.TempDir()
	ca, token := filepath.Join(dir, "ca.crt"), filepath.Join(dir, "token")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	publish := func(value string) {
		t.Helper()
		if err := os.WriteFile(token+".new", []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(token+".new", token); err != nil {
			t.Fatal(err)
		}
	}
	publish("first\n")
	client, err := newAPIClient(server.URL, ca, token)
	if err != nil {
		t.Fatal(err)
	}
	defer client.http.CloseIdleConnections()
	request := func(want string) {
		t.Helper()
		resp, err := client.http.Get(client.base)
		if resp != nil {
			resp.Body.Close()
		}
		if want == "" {
			if err == nil || strings.Contains(err.Error(), "sensitive") || len(seen) != 0 {
				t.Fatal("invalid token must fail locally without disclosing contents")
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if <-seen != "Bearer "+want {
			t.Fatal("unexpected Authorization header")
		}
	}
	request("first")
	publish("second")
	request("second")
	for _, value := range []string{"", "sensitive\r\nX-Header: extra", "sensitive value", "\u00A0sensitive", "sensitive\v", strings.Repeat("t", 64*1024+1)} {
		publish(value)
		request("")
	}
	if err := os.Remove(token); err != nil {
		t.Fatal(err)
	}
	request("")
	publish("restored")
	request("restored")
	if client.token != "first" {
		t.Fatal("credential refresh changed the identity used to group initial informer sources")
	}
}

func TestCredentialFileBounds(t *testing.T) {
	dir := t.TempDir()
	if _, err := loadBearerToken(dir); err == nil {
		t.Fatal("accepted directory as bearer token")
	}
	path := filepath.Join(dir, "token")
	value := strings.Repeat("x", 64*1024)
	if err := os.WriteFile(path, []byte(value), 0600); err != nil {
		t.Fatal(err)
	}
	if got, err := loadBearerToken(path); got != value || err != nil {
		t.Fatal("rejected maximum-size bearer token")
	}
	if err := os.WriteFile(path, []byte(value+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadBearerToken(path); err == nil {
		t.Fatal("size limit must apply before whitespace trimming")
	}
}
