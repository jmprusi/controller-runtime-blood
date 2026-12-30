package main

import (
	"fmt"
	"strings"
	"testing"
)

func TestKubeconfigServerOptions(t *testing.T) {
	selector := Kubeconfig{Path: "fixture/config", ServerOptions: true}
	fixture := func(path, serverName string) []byte {
		replacement := fmt.Sprintf("%q", "https://[::1]:8443"+path)
		if serverName != "" {
			replacement += "\n    tls-server-name: " + serverName
		}
		return []byte(strings.Replace(configFixture, "https://[::1]:8443", replacement, 1))
	}
	const prefix = "/clusters/test-1.0_A~b"
	cfg, err := selector.parse(fixture(prefix, "API.Example"))
	if err != nil || cfg.endpoint != "https://[::1]:8443" || cfg.basePath != prefix || cfg.serverName != "api.example" || cfg.tokenFile != "fixture/token" {
		t.Fatalf("unexpected kubeconfig endpoint: %v", err)
	}
	for _, s := range []string{"127.0.0.2", `"::1"`, `"2001:db8::1"`, "", "api.example"} {
		if _, err := selector.parse(fixture("", s)); err != nil {
			t.Errorf("valid name %q rejected: %v", s, err)
		}
	}
	for _, s := range []string{`""`, "null", "true", `"*.example"`, `"[::1]"`, "api.example.", "api.example:6443", "127.0.0.01", "127.0.0.999", "a_1", "a/b", "a@b", `"::1%lo0"`} {
		if _, err := selector.parse(fixture("", s)); err != errKubeconfig {
			t.Errorf("accepted server name %q: %v", s, err)
		}
	}
	for _, path := range []string{"/.", "/a/../b", "/a//b", "//a", "/a/", "/a/%2F", "/a?token=redact", "/a#ref", "/a b", "/x\\y", "/x:y", "/à", "/x@y", "/x;redirect"} {
		if _, err := selector.parse(fixture(path, "api.example")); err != errKubeconfig {
			t.Errorf("accepted path %q: %v", path, err)
		}
	}
	selector.ServerOptions = false
	for _, raw := range [][]byte{fixture(prefix, ""), fixture("", "api.example")} {
		if _, err := selector.parse(raw); err != errKubeconfig {
			t.Error("allowed opt-in server options by default")
		}
	}
	if _, err := connectionFor("https://example.test", "ca", "", Kubeconfig{ServerOptions: true}); err == nil {
		t.Error("accepted server options on direct endpoint")
	}
}

func TestProxyIdentityIsPartOfSharedSource(t *testing.T) {
	m := Manager{}
	b := &Binding{api: &apiClient{base: "https://127.0.0.1:6443/one", serverName: "api.example"}, resource: Resource{"v1", "ConfigMap", "dev"}}
	first := m.keyFor(b, 0)
	b.api.serverName = "other.example"
	if first == m.keyFor(b, 0) {
		t.Fatal("verified server name ignored")
	}
	b.api.serverName = "api.example"
	b.api.base = "https://127.0.0.1:6443/two"
	if first == m.keyFor(b, 0) {
		t.Fatal("base path ignored")
	}
}
