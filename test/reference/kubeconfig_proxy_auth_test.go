package main

import (
	"encoding/base64"
	"encoding/pem"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestKubeProxyAuthURL(t *testing.T) {
	for _, pair := range []struct{ raw, decoded string }{
		{"u+l%40:p%20w%2F%3f:a%3A%25", "u+l@:p w/?:a:%"},
		{"%C3%A9:%F0%9F%9A%80", "é:🚀"},
		{strings.Repeat("%41", 256) + ":" + strings.Repeat("x", 256), strings.Repeat("A", 256) + ":" + strings.Repeat("x", 256)},
	} {
		raw := "http://" + pair.raw + "@[::1]"
		host, basic, err := selectedProxy(raw, true)
		if err != nil || host != "[::1]:80" || basic != base64.StdEncoding.EncodeToString([]byte(pair.decoded)) {
			t.Fatal("bad CONNECT authority or encoding")
		}
		if _, _, err := selectedProxy(raw, false); err != errKubeconfig {
			t.Fatal("credentials accepted without explicit auth")
		}
	}
	for i, info := range []string{"", "user", "u%3Ap", "user:", ":pass", "u%3a:p", "u@other:p", "x#y:p", "x/y:p", "x:p?q", "x:é", "x p:p", "x:%0a", "x:%7f", "x:%C2%9F", "u:%ff", "%00:x", "u:%", "u:%x1", "u:%AA", "u:%c0%af", strings.Repeat("x", 257) + ":p", "u:" + strings.Repeat("%41", 257)} {
		host, basic, err := selectedProxy("http://"+info+"@example.test:3128", true)
		if err != errKubeconfig || host != "" || basic != "" {
			t.Fatalf("invalid proxy credential accepted at index %d", i)
		}
	}
}

func TestKubeProxyAuthSelection(t *testing.T) {
	k := Kubeconfig{Path: "local", Proxy: true, ProxyAuth: true}
	doc := func(proxy string) []byte {
		return []byte(strings.Replace(configFixture, "insecure-skip-tls-verify: false", "proxy-url: "+proxy, 1))
	}
	raw := doc("http://user:pass@proxy.test:8080")
	cfg, err := k.parse(raw)
	if err != nil || cfg.proxy != "proxy.test:8080" || cfg.proxyBasic != "dXNlcjpwYXNz" || cfg.tokenFile != "token" || cfg.token != "" {
		t.Fatal("proxy credentials were not kept separate from API auth")
	}
	if _, err := k.parse(doc("http://proxy.test")); err != errKubeconfig {
		t.Fatal("proxy requires credentials")
	}
	k.Context = "two"
	if _, err := k.parse(raw); err != errKubeconfig {
		t.Fatal("credentials leaked from a different cluster")
	}
	k.Proxy = false
	if _, err := k.parse(raw); err != errKubeconfig {
		t.Fatal("auth alone cannot enable a proxy")
	}
	k.ProxyAuth = false
	if _, err := k.parse(raw); err != nil {
		t.Fatal("ignored proxy changed another context")
	}
	if _, err := connectionFor("8443", "", "", Kubeconfig{ProxyAuth: true}); err == nil {
		t.Fatal("proxy auth requires kubeconfig")
	}
}

func TestKubeProxyAuthBoundaries(t *testing.T) {
	server := httptest.NewTLSServer(nil)
	defer server.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	key := func(info string) sourceKey {
		t.Helper()
		cfg := connectionConfig{endpoint: server.URL, caData: ca, proxy: "proxy.test:80"}
		if info != "" {
			_, basic, err := selectedProxy("http://"+info+"@proxy.test", true)
			if err != nil {
				t.Fatal("failed to validate fixture")
			}
			cfg.proxyBasic = basic
		}
		c, err := newConfiguredClient(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer c.http.CloseIdleConnections()
		return (Manager{}).keyFor(&Binding{api: c}, 0)
	}
	first := key("user:one")
	if first == key("") || first == key("user:two") || first != key("user:%6Fne") || first.token != "" || first.proxy != "proxy.test:80" {
		t.Fatal("proxy identity missing from informer sharing or exposed on origin")
	}
}
