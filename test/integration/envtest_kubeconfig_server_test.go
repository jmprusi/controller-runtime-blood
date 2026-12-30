//go:build envtest

package integration

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// The proxy records only the operation and resource path. Authentication,
// authorization, discovery, mutations and watch streams run on envtest.
type apiTrace struct {
	sync.Mutex
	counts map[string]int
}

func (a *apiTrace) count(op string) int {
	a.Lock()
	defer a.Unlock()
	return a.counts[op]
}

func (a *apiTrace) require(t *testing.T, ops ...string) {
	t.Helper()
	a.Lock()
	defer a.Unlock()
	for _, op := range ops {
		if a.counts[op] == 0 {
			t.Errorf("missing %s in %v", op, a.counts)
		}
	}
}

// Use a different trust root and TLS name at the front end. Forward the
// caller's short-lived credentials unchanged. Never use an admin transport.
func proxyKubeconfig(t *testing.T, c *testCluster) (*apiTrace, *rest.Config) {
	t.Helper()
	return proxyKubeconfigProtocol(t, c, false)
}

func proxyKubeconfigProtocol(t *testing.T, c *testCluster, http2 bool) (*apiTrace, *rest.Config) {
	t.Helper()
	return proxyKubeconfigIntercept(t, c, http2, nil)
}

// An interceptor can finish a specific request before forwarding it. Validate
// the real credentials and transport first, including on interrupted requests.
func proxyKubeconfigIntercept(t *testing.T, c *testCluster, http2 bool, intercept func(*http.Request, string) bool) (*apiTrace, *rest.Config) {
	t.Helper()
	return proxyKubeconfigHooks(t, c, http2, intercept, nil)
}

// The response hook can delay a real watch stream without delaying the
// corresponding mutation or changing its response body.
func proxyKubeconfigHooks(t *testing.T, c *testCluster, http2 bool, intercept func(*http.Request, string) bool, response func(*http.Response)) (*apiTrace, *rest.Config) {
	t.Helper()
	target, err := url.Parse(c.cfg.Host)
	checkAPI(t, err)
	roots := x509.NewCertPool()
	if target.Scheme != "https" || !net.ParseIP(target.Hostname()).IsLoopback() || !roots.AppendCertsFromPEM(c.cfg.CAData) {
		t.Fatal("expected a disposable loopback API with a CA")
	}
	const prefix = "/tenant/dev-1/kubernetes"
	const verifiedName = "gateway.example.test"
	ca, issue := rotationIssuer(t, verifiedName)
	leaf := issue(t)
	keyPair, err := tls.X509KeyPair(leaf.cert, leaf.key)
	checkAPI(t, err)
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}
	t.Cleanup(transport.CloseIdleConnections)
	trace := &apiTrace{counts: map[string]int{}}
	proxy := &httputil.ReverseProxy{
		Transport:     transport,
		FlushInterval: -1,
		Rewrite: func(r *httputil.ProxyRequest) {
			r.Out.URL.Path = strings.TrimPrefix(r.In.URL.Path, prefix)
			r.Out.URL.RawPath = ""
			r.SetURL(target)
		},
		ModifyResponse: func(r *http.Response) error {
			if r.StatusCode == http.StatusNotFound || (r.StatusCode >= 200 && r.StatusCode < 300) {
				outcome := "ok "
				if r.StatusCode == http.StatusNotFound {
					outcome = "missing "
				}
				trace.Lock()
				trace.counts[outcome+r.Request.Method+" "+r.Request.URL.Path]++
				trace.Unlock()
			}
			if response != nil {
				response(r)
			}
			return nil
		},
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || r.TLS.ServerName != verifiedName || r.Host != r.Context().Value(http.LocalAddrContextKey).(net.Addr).String() ||
			r.Header.Get("Authorization") != "Bearer "+c.cfg.BearerToken || !strings.HasPrefix(r.URL.Path, prefix+"/") {
			t.Errorf("unexpected TLS identity, authority, credential or prefix for %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if http2 && (r.ProtoMajor != 2 || r.TLS.NegotiatedProtocol != "h2") || !http2 && r.ProtoMajor != 1 {
			t.Errorf("unexpected protocol %s (ALPN %q) for %s %s", r.Proto, r.TLS.NegotiatedProtocol, r.Method, r.URL.Path)
			w.WriteHeader(http.StatusHTTPVersionNotSupported)
			return
		}
		method := r.Method
		if watch := r.URL.Query().Get("watch"); watch == "true" || watch == "1" {
			method = "WATCH"
		}
		trace.Lock()
		op := method + " " + strings.TrimPrefix(r.URL.Path, prefix)
		trace.counts[op]++
		trace.Unlock()
		if intercept != nil && intercept(r, op) {
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	server.EnableHTTP2 = http2
	server.TLS = &tls.Config{Certificates: []tls.Certificate{keyPair}, MinVersion: tls.VersionTLS13}
	server.StartTLS()
	t.Cleanup(server.Close)
	t.Cleanup(server.CloseClientConnections)
	checkAPI(t, server.Certificate().VerifyHostname(verifiedName))
	if server.Certificate().VerifyHostname("127.0.0.1") == nil {
		t.Fatal("proxy certificate must require the TLS name override")
	}
	checkAPI(t, os.WriteFile(filepath.Join(c.dir, "proxy-ca.crt"), ca, 0600))
	configPath := filepath.Join(c.dir, "operator.yaml")
	config, err := os.ReadFile(configPath)
	checkAPI(t, err)
	front := strings.Replace(string(config), c.cfg.Host, server.URL+prefix, 1)
	front = strings.Replace(front, "certificate-authority: ca.crt", "certificate-authority: proxy-ca.crt\n    tls-server-name: "+verifiedName, 1)
	checkAPI(t, os.WriteFile(configPath, []byte(front), 0600))

	rules := clientcmd.ClientConfigLoadingRules{ExplicitPath: configPath}
	raw, err := rules.Load()
	checkAPI(t, err)
	cfg, err := clientcmd.NewNonInteractiveClientConfig(*raw, raw.CurrentContext, &clientcmd.ConfigOverrides{}, &rules).ClientConfig()
	checkAPI(t, err)
	if cfg.Host != server.URL+prefix || cfg.ServerName != verifiedName {
		t.Fatal("proxy kubeconfig did not resolve as expected")
	}
	return trace, cfg
}

func TestKubernetesKubeconfigServerOptions(t *testing.T) {
	exerciseKubeconfigGateway(t, false)
}

func TestKubernetesHTTP2(t *testing.T) {
	exerciseKubeconfigGateway(t, true)
}

func exerciseKubeconfigGateway(t *testing.T, http2 bool) {
	t.Helper()
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		t.Run(binary, func(t *testing.T) {
			c := provisionOperator(t, cfg, "front-"+binary)
			trace, front := proxyKubeconfigProtocol(t, c, http2)
			flags := []string{"--kubeconfig-server-options"}
			if http2 {
				flags = append(flags, "--http2")
			}
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return RunUpstreamGreeting(ctx, front, c.ns) }
			}
			c.exerciseOperator(t, binary, upstream, "kubeconfig", c.configured, flags...)
			roots := "/apis/lab.example/v1/namespaces/" + c.ns + "/greetings"
			children := "/api/v1/namespaces/" + c.ns + "/configmaps"
			trace.require(t, "WATCH "+roots, "PATCH "+roots+"/hello", "PATCH "+roots+"/hello/status",
				"WATCH "+children, "POST "+children, "PATCH "+children+"/hello", "DELETE "+children+"/hello")
		})
	}
}
