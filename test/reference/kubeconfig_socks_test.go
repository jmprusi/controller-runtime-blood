package main

import (
	"bufio"
	"bytes"
	"io"
	"net/url"
	"strings"
	"testing"
)

func TestKubeSOCKSSelection(t *testing.T) {
	selector := Kubeconfig{Path: "local", Proxy: true}
	doc := func(raw string) []byte {
		return []byte(strings.Replace(configFixture, "insecure-skip-tls-verify: false", "proxy-url: "+raw, 1))
	}
	config, err := selector.parse(doc("socks5://proxy.test"))
	if err != nil || config.proxy != "socks5://proxy.test:1080" || config.proxyBasic != "" {
		t.Fatal("anonymous SOCKS selection")
	}
	selector.ProxyAuth = true
	auth, err := selector.parse(doc("socks5://user:%70ass@[::1]:8001"))
	if err != nil || auth.proxy != "socks5://[::1]:8001" || auth.proxyBasic != "dXNlcjpwYXNz" {
		t.Fatal("authenticated SOCKS selection")
	}
	for _, raw := range []string{"socks5://proxy.test", "socks5://u:@p", "socks5://u%3A:p@p", "socks5://u:p@p/", "socks5://u:p@p?", "socks5://u:p@p#", "socks5h://u:p@p"} {
		if _, err := selector.parse(doc(raw)); err != errKubeconfig {
			t.Fatal("accepted invalid SOCKS config")
		}
	}
	max := strings.Repeat("x", 255)
	if _, _, err := selectedProxy("socks5://"+max+":"+max+"@proxy.test", true); err != nil {
		t.Fatal("valid 255-byte credentials rejected")
	}
	for _, pair := range []string{max + "x:p", "u:" + max + "x"} {
		if _, _, err := selectedProxy("socks5://"+pair+"@proxy.test", true); err == nil {
			t.Fatal("accepted oversized credentials")
		}
	}
	m := Manager{}
	b := &Binding{api: &apiClient{base: config.endpoint, proxy: config.proxy}}
	key := m.keyFor(b, 0)
	b.api.proxy = "proxy.test:1080"
	if key == m.keyFor(b, 0) {
		t.Fatal("HTTP and SOCKS feeds crossed")
	}
}

func TestKubeSOCKSTarget(t *testing.T) {
	for host, want := range map[string][]byte{
		"api.example":    append(append([]byte{5, 1, 0, 3, 11}, []byte("api.example")...), 1, 187),
		"127.0.0.1:6443": {5, 1, 0, 1, 127, 0, 0, 1, 25, 43},
		"[::1]:443":      {5, 1, 0, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 187},
	} {
		got := socksTarget(&url.URL{Host: host})
		if !bytes.Equal(got, want) {
			t.Fatalf("bad target %s: %v", host, got)
		}
	}
}

type socksFrames struct {
	bytes.Buffer
	replies [][]byte
}

func (s *socksFrames) Read(p []byte) (int, error) {
	if len(s.replies) == 0 {
		return 0, io.EOF
	}
	n := copy(p, s.replies[0])
	s.replies = s.replies[1:]
	return n, nil
}

func TestKubeSOCKSHandshake(t *testing.T) {
	const basic = "dXNlcjpwYXNz"
	peer := &socksFrames{replies: [][]byte{{5}, {2}, {1, 0}, {5, 0, 0, 3, 1}, {'x', 0, 0}}}
	target := socksTarget(&url.URL{Host: "api.example"})
	if !socksHandshake(peer, target, basic) {
		t.Fatal("fragmented response rejected")
	}
	want := append([]byte{5, 1, 2, 1, 4, 'u', 's', 'e', 'r', 4, 'p', 'a', 's', 's'}, target...)
	if !bytes.Equal(peer.Bytes(), want) {
		t.Fatal("unexpected SOCKS auth or connect")
	}
	for _, choice := range [][]byte{{5, 0}, {5, 255}, {4, 2}, {5, 2, 1}} {
		proxy := &socksFrames{replies: [][]byte{choice}}
		if socksHandshake(proxy, target, basic) || !bytes.Equal(proxy.Bytes(), []byte{5, 1, 2}) {
			t.Fatal("auth method downgrade")
		}
	}
	for _, raw := range [][]byte{{5, 0, 1, 1}, {5, 4, 0, 1}, {5, 0, 0, 2}, {5, 0, 0, 3, 0, 0, 0}, {5, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0}} {
		if socksReply(bufio.NewReader(bytes.NewReader(raw))) {
			t.Fatal("malformed SOCKS reply")
		}
	}
}
