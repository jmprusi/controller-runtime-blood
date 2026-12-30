package conformance

import (
	"bytes"
	"crypto/tls"
	"errors"
	"net"
	"os"
	"strings"
	"testing"
)

func TestKubeconfigHTTPSProxy(t *testing.T) {
	testKubeconfigProxy(t, "https://", false)
}

func TestKubeconfigHTTPSProxyAuth(t *testing.T) {
	testKubeconfigProxy(t, "https://", true)
}

// This TLS endpoint terminates only the outer connection. The inner TLS
// handshake is forwarded verbatim to the independent Kubernetes HTTPS server.
type httpsProxyPeer struct {
	config         *tls.Config
	name           string
	reject         bool
	hello, release chan struct{}
}

func newHTTPSProxyPeer(t *testing.T, variant, name string, apiLeaf tls.Certificate, apiCA string) (*httpsProxyPeer, []string, string) {
	t.Helper()
	const caFlag = "--kubeconfig-proxy-ca-file="
	const nameFlag = "--kubeconfig-proxy-server-name="
	host := name
	if host == "" {
		host = "127.0.0.1"
	}
	if variant == "outer-wrong-san" {
		host = "unrelated-proxy.invalid"
	}
	leaf, ca := clientChain(t, host)
	proxyCA := strings.TrimPrefix(ca, "--ca-file=")
	p := &httpsProxyPeer{name: name, hello: make(chan struct{}, 1), release: make(chan struct{})}
	if net.ParseIP(name) != nil {
		p.name = ""
	}
	switch variant {
	case "outer-api-trust":
		// Only the API trust store can validate this proxy leaf.
		leaf = apiLeaf
	case "inner-proxy-trust":
		// Only the proxy trust store can validate the API leaf. Give the
		// outer endpoint that same certificate so its own check succeeds.
		leaf = apiLeaf
		apiCA, proxyCA = proxyCA, apiCA
	case "outer-untrusted":
		_, other := clientChain(t, host)
		proxyCA = strings.TrimPrefix(other, "--ca-file=")
	case "ca-bundle", "ca-at-limit", "ca-too-large", "ca-malformed", "ca-empty":
		pem, err := os.ReadFile(proxyCA)
		if err != nil {
			t.Fatal(err)
		}
		switch variant {
		case "ca-bundle":
			pem = append([]byte("Loopback proxy roots\n"), bytes.Repeat(pem, 2)...)
		case "ca-at-limit", "ca-too-large":
			n := 4 << 20
			if variant == "ca-too-large" {
				n++
			}
			pem = append(pem, bytes.Repeat([]byte{' '}, n-len(pem))...)
		case "ca-malformed":
			pem = []byte("-----BEGIN CERTIFICATE-----\n" + fixtureSecret + "\n-----END CERTIFICATE-----\n")
		case "ca-empty":
			pem = nil
		}
		if err := os.WriteFile(proxyCA, pem, 0600); err != nil {
			t.Fatal(err)
		}
	}
	p.reject = strings.HasPrefix(variant, "outer-")
	p.config = &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{leaf},
		NextProtos: []string{"h2", "http/1.1"},
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			if hello.ServerName != p.name {
				t.Error("wrong proxy SNI")
			}
			for _, proto := range hello.SupportedProtos {
				if proto != "http/1.1" {
					t.Error("offered non-HTTP/1.1 protocol to CONNECT proxy")
				}
			}
			select {
			case p.hello <- struct{}{}:
			default:
			}
			switch variant {
			case "outer-stall":
				<-p.release
			case "outer-abort":
				return nil, errors.New("proxy closed before CONNECT")
			}
			return nil, nil
		},
	}
	switch variant {
	case "outer-tls12":
		p.config.MinVersion = tls.VersionTLS12
		p.config.MaxVersion = tls.VersionTLS12
	case "no-alpn":
		p.config.NextProtos = nil
	case "proxy-requests-client-identity":
		p.config.ClientAuth = tls.RequestClientCert
	case "outer-requires-client-identity":
		p.config.ClientAuth = tls.RequireAnyClientCert
	}
	flags := []string{caFlag + proxyCA}
	if name != "" {
		flags = append(flags, nameFlag+name)
	}
	switch variant {
	case "proxy-https":
		flags = nil
	case "no-proxy-ca":
		flags = []string{nameFlag + "localhost"}
	case "missing-ca-path":
		flags = []string{caFlag + proxyCA + ".absent"}
	case "empty-ca-path":
		flags = []string{caFlag}
	case "duplicate-proxy-ca":
		flags = append(flags, caFlag+proxyCA)
	case "duplicate-proxy-name":
		flags = append(flags, nameFlag+"localhost", nameFlag+"other.test")
	case "bare-proxy-name":
		flags = append(flags, "--kubeconfig-proxy-server-name")
	case "empty-proxy-name":
		flags = append(flags, nameFlag)
	case "port-proxy-name":
		flags = append(flags, nameFlag+"local:443")
	case "wildcard-proxy-name":
		flags = append(flags, nameFlag+"*.test")
	case "trailing-dot-proxy-name":
		flags = append(flags, nameFlag+"proxy.test.")
	case "directory-proxy-ca":
		flags = []string{caFlag + t.TempDir()}
	}
	return p, flags, apiCA
}

func (p *httpsProxyPeer) wrap(t *testing.T, raw net.Conn) net.Conn {
	t.Helper()
	tunnel := tls.Server(raw, p.config)
	err := tunnel.Handshake()
	state := tunnel.ConnectionState()
	if len(state.PeerCertificates) != 0 {
		t.Error("Kubernetes client certificate disclosed to proxy")
	}
	if p.reject {
		if err == nil {
			t.Error("accepted invalid outer TLS identity or protocol")
		}
		return nil
	}
	if err != nil {
		t.Errorf("outer TLS handshake failed: %v", err)
		return nil
	}
	if state.Version != tls.VersionTLS13 || state.ServerName != p.name || state.NegotiatedProtocol != "" && state.NegotiatedProtocol != "http/1.1" {
		t.Error("unexpected proxy TLS version, SNI or ALPN")
	}
	return tunnel
}
