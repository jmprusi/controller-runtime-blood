//go:build envtest

package integration

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// The only destination is the private API server chosen by the test. The
// virtual hostname exists solely at this proxy. The inner TLS stream is
// always passed through to the API server.
type fixedTunnel struct {
	sync.Mutex
	active     map[net.Conn]struct{}
	opens      atomic.Int64
	url        string
	proxyCA    []byte
	proxyFlags []string
}

func (p *fixedTunnel) interrupt() int {
	p.Lock()
	defer p.Unlock()
	for conn := range p.active {
		_ = conn.Close()
	}
	return len(p.active)
}

const (
	tunnelUser     = "worker+network@example.invalid"
	tunnelPassword = "sample:/paß?#%"
)

func tunnelBasic() string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(tunnelUser+":"+tunnelPassword))
}

func newFixedTunnel(t *testing.T, server, authority string, authenticate bool) *fixedTunnel {
	return newCONNECTTunnel(t, server, authority, authenticate, false)
}

func newCONNECTTunnel(t *testing.T, server, authority string, authenticate, secure bool) *fixedTunnel {
	t.Helper()
	local, err := url.Parse(server)
	if err != nil || local.Scheme != "https" || !net.ParseIP(local.Hostname()).IsLoopback() || local.Port() == "" || local.User != nil {
		t.Fatal("tunnel must target the disposable loopback control plane")
	}
	p := &fixedTunnel{active: map[net.Conn]struct{}{}}
	var handlers sync.WaitGroup
	gateway := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlers.Add(1)
		defer handlers.Done()
		if r.Method != "CONNECT" || r.Host != authority || r.RequestURI != authority || r.ContentLength != 0 || len(r.TransferEncoding) > 0 {
			t.Error("CONNECT must name only the virtual API authority")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if secure && (r.TLS == nil || r.TLS.ServerName != testProxyName || r.TLS.Version != tls.VersionTLS13 || len(r.TLS.PeerCertificates) > 0 || r.ProtoMajor != 1) {
			t.Error("expected a TLS 1.3 CONNECT with the dedicated proxy name and no API client certificate")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if authenticate {
			values := r.Header.Values("Proxy-Authorization")
			if len(values) != 1 || values[0] != tunnelBasic() {
				t.Error("missing or incorrect proxy credentials")
				w.WriteHeader(http.StatusProxyAuthRequired)
				return
			}
			r.Header.Del("Proxy-Authorization")
		}
		for k := range r.Header {
			if k != "User-Agent" && k != "Proxy-Connection" {
				t.Error("unexpected header in CONNECT")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}
		dialer := net.Dialer{Timeout: 3 * time.Second}
		backend, err := dialer.DialContext(r.Context(), "tcp", local.Host)
		if err != nil {
			t.Errorf("dial local control plane: %v", err)
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer backend.Close()
		frontend, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		defer frontend.Close()
		p.Lock()
		p.active[frontend] = struct{}{}
		p.Unlock()
		defer func() { p.Lock(); delete(p.active, frontend); p.Unlock() }()
		if _, err = rw.WriteString("HTTP/1.1 200 Connection Established\r\nVia: 1.1 local-gateway\r\n\r\n"); err != nil || rw.Flush() != nil {
			return
		}
		p.relay(t, frontend, backend, rw.Reader)
	}))
	if secure {
		p.startHTTPS(t, gateway)
	} else {
		gateway.Start()
	}
	p.url = gateway.URL
	if authenticate {
		u, err := url.Parse(gateway.URL)
		checkAPI(t, err)
		u.User = url.UserPassword(tunnelUser, tunnelPassword)
		p.url = u.String()
	}
	t.Cleanup(func() {
		gateway.Close()
		p.interrupt()
		handlers.Wait()
	})
	return p
}

func (p *fixedTunnel) relay(t *testing.T, frontend, backend net.Conn, input *bufio.Reader) {
	t.Helper()
	first, err := input.Peek(3)
	if err != nil {
		return
	}
	if first[0] != 0x16 || first[1] != 0x03 {
		t.Error("tunneled connection did not start with a TLS handshake")
		return
	}
	p.opens.Add(1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.Copy(frontend, backend)
		_ = frontend.Close()
	}()
	_, _ = io.Copy(backend, input)
	_ = backend.Close()
	<-done
}

func (p *fixedTunnel) configure(t *testing.T, c *testCluster, server string) *rest.Config {
	t.Helper()
	path := filepath.Join(c.dir, "operator.yaml")
	config, err := clientcmd.LoadFromFile(path)
	checkAPI(t, err)
	selected := config.Clusters[config.Contexts[config.CurrentContext].Cluster]
	local, err := url.Parse(selected.Server)
	checkAPI(t, err)
	selected.Server = server
	selected.TLSServerName = local.Hostname()
	selected.ProxyURL = p.url
	checkAPI(t, clientcmd.WriteToFile(*config, path))
	rules := &clientcmd.ClientConfigLoadingRules{ExplicitPath: path}
	config, err = rules.Load()
	checkAPI(t, err)
	cfg, err := clientcmd.NewNonInteractiveClientConfig(*config, config.CurrentContext, &clientcmd.ConfigOverrides{}, rules).ClientConfig()
	checkAPI(t, err)
	if cfg.Host != server || cfg.ServerName != local.Hostname() || cfg.Proxy == nil {
		t.Fatal("kubeconfig lost the virtual authority, TLS identity or proxy")
	}
	if p.proxyCA != nil {
		p.configureHTTPS(t, c, cfg)
	}
	return cfg
}

// No DNS resolution of the virtual host is possible. Drop all active tunnels
// between revisions so both cache streams and mutation clients must recover.
func TestKubernetesKubeconfigProxy(t *testing.T) {
	exerciseKubernetesProxy(t, newFixedTunnel)
}

func exerciseKubernetesProxy(t *testing.T, newTunnel func(*testing.T, string, string, bool) *fixedTunnel) {
	t.Helper()
	cfg, env := startDisposableAPI(t, nil)
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		for _, mode := range []string{"token", "certificate", "token-auth", "certificate-auth"} {
			t.Run(binary+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 28*time.Second)
				defer cancel()
				ns := "proxy-" + binary + "-" + mode
				var c *testCluster
				host := "cluster-only.invalid"
				authority := net.JoinHostPort(host, "443")
				authenticate := strings.HasSuffix(mode, "-auth")
				if strings.HasPrefix(mode, "certificate") {
					c = certificateOperator(t, cfg, env, ns, greetingPermissions())
					writeCertificateConfig(t, c.cfg, filepath.Join(c.dir, "operator.yaml"), true)
					host += ":8443"
					authority = host
				} else {
					c = provisionOperator(t, cfg, ns)
				}
				gateway := newTunnel(t, c.cfg.Host, authority, authenticate)
				proxied := gateway.configure(t, c, "https://"+host)
				var upstream func(context.Context) error
				if binary == "upstream" {
					upstream = func(ctx context.Context) error { return RunUpstreamGreeting(ctx, proxied, ns) }
				}
				args := []string{"kubeconfig", ns, "--watch", "--http2", "--kubeconfig-server-options", "--kubeconfig-proxy"}
				args = append(args, gateway.proxyFlags...)
				if authenticate {
					args = append(args, "--kubeconfig-proxy-auth")
				}
				if binary != "greeting" {
					args = append([]string{"operator"}, args...)
				}
				run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.configured(ctx, binary, args...) }, upstream)
				defer run.stop(t)
				obj := upstreamGreeting()
				obj.SetNamespace(ns)
				obj.SetName("tunneled")
				obj.Object["spec"] = map[string]any{"message": "first"}
				original, err := c.greetings.Create(ctx, obj, metav1.CreateOptions{})
				checkAPI(t, err)
				check := func(message string, generation int64) {
					t.Helper()
					awaitOperator(t, run, "through proxy "+message, func() (bool, string) {
						root, err := c.greetings.Get(ctx, obj.GetName(), metav1.GetOptions{})
						checkAPI(t, err)
						ready, _, _ := unstructured.NestedBool(root.Object, "status", "ready")
						observed, _, _ := unstructured.NestedInt64(root.Object, "status", "observedGeneration")
						if !ready || observed != generation {
							return false, fmt.Sprintf("ready=%t, observed generation %d, tunnels %d", ready, observed, gateway.opens.Load())
						}
						child, err := c.admin.CoreV1().ConfigMaps(ns).Get(ctx, obj.GetName(), metav1.GetOptions{})
						checkAPI(t, err)
						return child.Data["message"] == message && metav1.IsControlledBy(child, original), "waiting for owned ConfigMap to match the message"
					})
				}
				check("first", original.GetGeneration())
				before := gateway.opens.Load()
				if before == 0 || gateway.interrupt() == 0 {
					t.Fatal("no active TLS tunnels to interrupt")
				}
				updated, err := c.greetings.Patch(ctx, obj.GetName(), types.MergePatchType, []byte(`{"spec":{"message":"second"}}`), metav1.PatchOptions{})
				checkAPI(t, err)
				check("second", updated.GetGeneration())
				if gateway.opens.Load() <= before {
					t.Fatal("no verified reconnect through the proxy")
				}
				run.stop(t)
				for _, secret := range []string{tunnelUser, tunnelPassword, strings.TrimPrefix(tunnelBasic(), "Basic "), url.UserPassword(tunnelUser, tunnelPassword).String()} {
					if strings.Contains(run.out.String(), secret) {
						t.Fatal("operator disclosed a proxy credential")
					}
				}
				if strings.Contains(run.out.String(), c.cfg.BearerToken) && c.cfg.BearerToken != "" {
					t.Fatal("operator disclosed its token")
				}
			})
		}
	}
}
