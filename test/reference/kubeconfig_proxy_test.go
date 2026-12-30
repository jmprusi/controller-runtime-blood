package main

import (
	"bufio"
	"strings"
	"testing"
)

func TestKubeProxySelectionAndIdentity(t *testing.T) {
	k := Kubeconfig{Path: "local", Proxy: true}
	doc := []byte(strings.Replace(configFixture, "insecure-skip-tls-verify: false", "proxy-url: http://proxy.test", 1))
	cfg, err := k.parse(doc)
	if err != nil || cfg.proxy != "proxy.test:80" || cfg.endpoint != "https://[::1]:8443" {
		t.Fatal("proxy must preserve original origin")
	}
	k.Context = "two"
	if _, err := k.parse(doc); err == nil {
		t.Fatal("selected cluster needs its own proxy")
	}
	k.Proxy = false
	if _, err := k.parse(doc); err != nil {
		t.Fatal("unselected proxy should have no effect")
	}
	k.Context = "one"
	if _, err := k.parse(doc); err == nil {
		t.Fatal("proxy requires explicit opt-in")
	}
	m := Manager{}
	b := &Binding{api: &apiClient{base: cfg.endpoint}}
	direct := m.keyFor(b, 0)
	b.api.proxy = cfg.proxy
	first := m.keyFor(b, 0)
	b.api.proxy = "proxy.test:8080"
	second := m.keyFor(b, 0)
	if direct == first || first == second {
		t.Fatal("proxy boundaries lost in shared feed identity")
	}
}

func TestKubeProxyAuthority(t *testing.T) {
	for _, raw := range []string{"http://proxy.test/", "http://a:", "http://a:0", "http://a:65536", "http://::1",
		"http://a?", "http://a#", "http://u@a", "http://a%2fb", "http://a\r\n", "https://a/", "socks5h://a"} {
		if _, err := kubeProxy(raw); err != errKubeconfig {
			t.Errorf("unsafe URL %q", raw)
		}
	}
	for raw, expected := range map[string]string{"https://a": "https://a:443", "http://[::1]": "[::1]:80", "http://proxy.test:3128": "proxy.test:3128"} {
		if got, err := kubeProxy(raw); err != nil || got != expected {
			t.Errorf("invalid proxy authority for %s", raw)
		}
	}
}

func TestKubeProxyHandshake(t *testing.T) {
	accept := func(s string) bool { return validConnectReply(bufio.NewReaderSize(strings.NewReader(s), 64<<10)) }
	const head = "HTTP/1.1 200 Connection established\r\n"
	if !accept(head+"X-Proxy: version\r\nContent-Length: 0\r\n\r\n") || !accept("HTTP/1.0 200\r\n\r\n") {
		t.Fatal("valid CONNECT response rejected")
	}
	for _, s := range []string{"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n", "HTTP/1.1 2000\r\n\r\n",
		head + "Transfer-Encoding: chunked\r\n\r\n", head + "Bad key: a\r\n\r\n", head + "\n", head + "\r\nx",
		head + "Content-Length: 0\r\ncontent-Length: 0\r\n\r\n", head + "Content-Length: 1\r\n\r\n",
		head + "Proxy-Connection: keep-alive, CLOSE\r\n\r\n", head + "X: " + strings.Repeat("x", 64<<10) + "\r\n\r\n"} {
		if accept(s) {
			t.Fatal("unsafe CONNECT response accepted")
		}
	}
}
