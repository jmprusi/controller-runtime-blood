package main

import (
	"encoding/pem"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestKubeHTTPSProxySelection(t *testing.T) {
	doc := func(proxy string) []byte {
		return []byte(strings.Replace(configFixture, "insecure-skip-tls-verify: false", "proxy-url: "+proxy, 1))
	}
	k := Kubeconfig{Path: "local", Proxy: true}
	if _, err := k.parse(doc("https://a")); err != errKubeconfig {
		t.Fatal("proxy TLS needs explicit trust")
	}
	k.ProxyCAFile = "proxy.pem"
	for _, url := range []string{"http://proxy.test", "socks5://proxy.test", "https://proxy.test/", "https://u:p@proxy.test"} {
		if _, err := k.parse(doc(url)); err != errKubeconfig {
			t.Fatal("unexpected proxy accepted")
		}
	}
	k.ProxyAuth, k.ProxyServerName = true, "Proxy.Example"
	cfg, err := k.parse(doc("https://user:pass@[::1]"))
	if err != nil || cfg.proxy != "https://[::1]:443" || cfg.proxyCAFile != "proxy.pem" ||
		cfg.proxyServerName != "proxy.example" || cfg.proxyBasic != "dXNlcjpwYXNz" || cfg.serverName != "" {
		t.Fatal("proxy identity missing or mixed with API credentials")
	}
}

func TestKubeHTTPSProxyFeedIdentity(t *testing.T) {
	server := httptest.NewTLSServer(nil)
	defer server.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	file := filepath.Join(t.TempDir(), "proxy.pem")
	key := func(bundle []byte, name, auth string) sourceKey {
		t.Helper()
		if err := os.WriteFile(file, bundle, 0600); err != nil {
			t.Fatal(err)
		}
		cfg := connectionConfig{endpoint: server.URL, caData: ca, proxy: "https://proxy.test:443",
			proxyCAFile: file, proxyServerName: name, proxyBasic: auth}
		c, err := newConfiguredClient(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer c.http.CloseIdleConnections()
		return (Manager{}).keyFor(&Binding{api: c}, 0)
	}
	first := key(ca, "", "")
	if first != key(ca, "proxy.test", "") || first == key(ca, "other.test", "") ||
		first == key(ca, "", "dXNlcjpwYXNz") || first == key(append(ca, ca...), "", "") {
		t.Fatal("proxy trust, peer and auth must partition shared sources")
	}
}
