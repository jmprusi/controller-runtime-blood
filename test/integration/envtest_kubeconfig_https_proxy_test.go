//go:build envtest

package integration

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"k8s.io/client-go/rest"
)

const testProxyName = "proxy-gateway.example.test"

func (p *fixedTunnel) startHTTPS(t *testing.T, gateway *httptest.Server) {
	t.Helper()
	ca, issue := rotationIssuer(t, testProxyName)
	leaf := issue(t)
	cert, err := tls.X509KeyPair(leaf.cert, leaf.key)
	checkAPI(t, err)
	p.proxyCA = ca
	gateway.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13, NextProtos: []string{"http/1.1"}, ClientAuth: tls.RequestClientCert}
	gateway.StartTLS()
	checkAPI(t, gateway.Certificate().VerifyHostname(testProxyName))
	if gateway.Certificate().VerifyHostname("127.0.0.1") == nil {
		t.Fatal("proxy must require the independent server name")
	}
}

func (p *fixedTunnel) configureHTTPS(t *testing.T, c *testCluster, cfg *rest.Config) {
	t.Helper()
	caFile := filepath.Join(c.dir, "connect-proxy-ca.crt")
	checkAPI(t, os.WriteFile(caFile, p.proxyCA, 0600))
	p.proxyFlags = []string{"--kubeconfig-proxy-ca-file=" + caFile, "--kubeconfig-proxy-server-name=" + testProxyName}
	// client-go has a single TLS profile. Supply an anonymous outer TLS
	// connection using its Dial hook, leaving HTTP CONNECT and origin TLS
	// (including the API certificate) to the normal net/http transport.
	endpoint, err := url.Parse(p.url)
	checkAPI(t, err)
	if endpoint.Scheme != "https" || !net.ParseIP(endpoint.Hostname()).IsLoopback() {
		t.Fatal("expected a local HTTPS proxy")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(p.proxyCA) {
		t.Fatal("missing proxy roots")
	}
	dialer := tls.Dialer{Config: &tls.Config{RootCAs: roots, ServerName: testProxyName, MinVersion: tls.VersionTLS13, NextProtos: []string{"http/1.1"}}}
	endpoint.Scheme = "http"
	cfg.Proxy = http.ProxyURL(endpoint)
	cfg.Dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if network != "tcp" || addr != endpoint.Host {
			return nil, fmt.Errorf("unexpected dial outside fixture proxy")
		}
		return dialer.DialContext(ctx, network, addr)
	}
}

func TestKubernetesKubeconfigHTTPSProxy(t *testing.T) {
	exerciseKubernetesProxy(t, func(t *testing.T, server, authority string, authenticate bool) *fixedTunnel {
		return newCONNECTTunnel(t, server, authority, authenticate, true)
	})
}
