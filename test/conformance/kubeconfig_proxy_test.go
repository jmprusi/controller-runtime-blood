package conformance

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// This listener never resolves or dials a CONNECT target. It can only bridge
// to the preselected loopback fixture. Only the original authority and a
// separately configured proxy credential may appear outside the TLS tunnel.
type tunnelProxy struct {
	endpoint  string
	calls     atomic.Int32
	connected chan struct{}
}

func httpConnectHeaders(t *testing.T, b *bufio.Reader, authority, credential string) bool {
	t.Helper()
	basic := base64.StdEncoding.EncodeToString([]byte(credential))
	line, err := b.ReadString('\n')
	if err != nil || line != "CONNECT "+authority+" HTTP/1.1\r\n" {
		t.Error("wrong CONNECT method, authority or HTTP version")
		return false
	}
	host, err := b.ReadString('\n')
	if err != nil || !strings.EqualFold(host, "Host: "+authority+"\r\n") {
		t.Error("missing or wrong cleartext Host")
		return false
	}
	if basic != "" {
		line, err := b.ReadString('\n')
		field, value, ok := strings.Cut(line, ": ")
		if err != nil || !ok || !strings.EqualFold(field, "Proxy-Authorization") || value != "Basic "+basic+"\r\n" {
			t.Error("missing or incorrect proxy authorization")
			return false
		}
	}
	end, err := b.ReadString('\n')
	if err != nil || end != "\r\n" || b.Buffered() != 0 {
		t.Error("unexpected cleartext proxy headers or body")
		return false
	}
	return true
}

func newTunnelProxy(t *testing.T, origin, scheme, authority, response, credential string, accept bool, outer *httpsProxyPeer) *tunnelProxy {
	t.Helper()
	l := loopback(t)
	p := &tunnelProxy{endpoint: scheme + l.Addr().String(), connected: make(chan struct{}, 1)}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			p.calls.Add(1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer c.Close()
				c.SetDeadline(time.Now().Add(16 * time.Second))
				if outer != nil {
					c = outer.wrap(t, c)
					if c == nil {
						return
					}
				}
				b := bufio.NewReader(c)
				reply := response
				if scheme == "socks5://" {
					var ok bool
					reply, ok = socksHandshake(t, c, b, authority, credential, response)
					if !ok {
						return
					}
				} else if !httpConnectHeaders(t, b, authority, credential) {
					return
				}
				select {
				case p.connected <- struct{}{}:
				default:
				}
				if reply != "" {
					if _, err := io.WriteString(c, reply); err != nil {
						return
					}
				}
				if !accept {
					// On denied or malformed CONNECT responses, no TLS or HTTP may
					// follow. An empty response holds CONNECT until shutdown.
					if scheme == "socks5://" && reply != "" {
						// A truncated SOCKS reply must end with EOF. The
						// opposite direction stays open to detect any retry.
						c.(*net.TCPConn).CloseWrite()
						// If trailing junk arrives in a later packet the TLS
						// handshake detects it. The origin must stay untouched.
						if strings.HasPrefix(reply, socksBoundReply("")) {
							return
						}
					}
					if _, err := b.ReadByte(); err == nil {
						t.Error("client sent data after failed CONNECT")
					} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
						t.Error("client never closed the proxy connection")
					}
					return
				}
				target, err := net.DialTimeout("tcp4", origin, 2*time.Second)
				if err != nil {
					t.Error(err)
					return
				}
				defer target.Close()
				// Close both directions on the first EOF, and join both copy loops
				// before tearing down the fixture.
				done := make(chan struct{})
				go func() { io.Copy(target, b); target.Close(); close(done) }()
				io.Copy(c, target)
				c.Close()
				<-done
			}()
		}
	}()
	t.Cleanup(func() {
		l.Close()
		if outer != nil {
			close(outer.release)
		}
		wg.Wait()
	})
	return p
}

func TestKubeconfigProxy(t *testing.T) {
	testKubeconfigProxy(t, "http://", false)
}

func TestKubeconfigProxyAuth(t *testing.T) {
	testKubeconfigProxy(t, "http://", true)
}

// Run the same TLS, routing, cancellation and failure contracts for all
// proxy modes. Authentication must change only the CONNECT handshake.
func testKubeconfigProxy(t *testing.T, scheme string, authenticated bool) {
	socks := scheme == "socks5://"
	secure := scheme == "https://"
	binary := clientBinary(t)
	const (
		option    = "--kubeconfig-proxy"
		authFlag  = "--kubeconfig-proxy-auth"
		proxyUser = "tunnel-user"
		proxyPass = "tunnel-secret"
		inactive  = "other-proxy-credential"
		bearer    = fixtureSecret + "-proxied"
		detail    = "sensitive-proxy-diagnostic"
		discovery = "/apis/lab.example/v1"
		prefix    = "/secret-prefix/team"
		targetDNS = "only-through-proxy.invalid"
		tlsName   = "api.example.test"
		success   = "HTTP/1.1 200 Connection Established\r\n\r\n"
	)
	type settings struct {
		target, override, prefix string
		failure, variant         string
		manager, h2, mtls, split bool
		userinfo, decoded        string
		proxyName                string
	}
	type fixture struct {
		*reconcileAPI
		proxy      *tunnelProxy
		outer      *httpsProxyPeer
		innerHello chan struct{}
		metrics    string
		checkLeaks func([]byte)
	}
	start := func(t *testing.T, opt settings) fixture {
		t.Helper()
		basic := ""
		if authenticated {
			if opt.variant != "invalid-userinfo" && opt.userinfo == "" {
				opt.userinfo = proxyUser + "%40dev%2B+:" + proxyPass + "%20%2F%3F%23%25%3A:!%C3%A9"
				opt.decoded = proxyUser + "@dev++:" + proxyPass + " /?#%::!é"
			}
			basic = base64.StdEncoding.EncodeToString([]byte(opt.decoded))
		}
		checkLeaks := func(raw []byte) {
			t.Helper()
			for _, secret := range []string{proxyUser, proxyPass, inactive, opt.userinfo, opt.decoded, basic} {
				if secret != "" && bytes.Contains(raw, []byte(secret)) {
					t.Error("proxy credential escaped the CONNECT handshake")
				}
			}
		}
		a := &reconcileAPI{root: opt.prefix + people}
		f := fixture{reconcileAPI: a, checkLeaks: checkLeaks}
		home := t.TempDir()
		var releaseInner chan struct{}
		var originConns, clientCerts atomic.Int32
		a.queueAPI = startScriptedEnv(t, binary, func(s *httptest.Server) ([]string, []string) {
			origin := s.Listener.Addr().String()
			host := opt.target
			if host == "" {
				host = origin
			}
			authority := host
			serverName, _, err := net.SplitHostPort(host)
			if err != nil {
				authority = net.JoinHostPort(host, "443")
				serverName = host
			}
			if opt.override != "" {
				serverName = opt.override
			}
			sni := serverName
			if net.ParseIP(sni) != nil {
				sni = ""
			}
			if opt.variant == "wrong-san" {
				serverName = "other.invalid"
			}
			cert, ca := clientChain(t, serverName)
			if opt.variant == "untrusted" {
				_, ca = clientChain(t, serverName)
			}
			caFile := strings.TrimPrefix(ca, "--ca-file=")
			write := func(name string, body []byte) string {
				t.Helper()
				path := filepath.Join(home, name)
				if err := os.WriteFile(path, body, 0600); err != nil {
					t.Fatal(err)
				}
				return path
			}
			config := func(name string, v object) string {
				t.Helper()
				data, err := json.Marshal(v)
				if err != nil {
					t.Fatal(err)
				}
				return write(name, data)
			}
			s.EnableHTTP2 = opt.h2
			s.Config.ErrorLog = log.New(io.Discard, "", 0)
			s.Config.ConnState = func(_ net.Conn, st http.ConnState) {
				if st == http.StateNew {
					originConns.Add(1)
				}
			}
			s.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
			if opt.variant == "inner-stall" {
				f.innerHello = make(chan struct{}, 1)
				releaseInner = make(chan struct{})
				s.TLS.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
					select {
					case f.innerHello <- struct{}{}:
					default:
					}
					<-releaseInner
					return nil, nil
				}
			}
			user := object{"token": bearer}
			var id testIdentity
			if opt.mtls {
				issuer := newServiceCA(t, "proxy-client")
				id = issueClientIdentity(t, issuer, serviceKey(t), "PRIVATE KEY", nil)
				write("client.pem", id.chain)
				write("client.key", id.key)
				user = object{"client-certificate": "client.pem", "client-key": "client.key"}
				s.TLS.ClientCAs = issuer.roots
				s.TLS.ClientAuth = tls.RequireAndVerifyClientCert
				s.TLS.VerifyPeerCertificate = func(raw [][]byte, _ [][]*x509.Certificate) error {
					if len(raw) > 0 {
						clientCerts.Add(1)
					}
					return nil
				}
			}
			handler := s.Config.Handler
			s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if len(r.Header.Values("Proxy-Authorization")) != 0 {
					t.Error("inner Kubernetes request carried proxy authorization")
				}
				checkLeaks([]byte(fmt.Sprint(r.Header, r.RequestURI)))
				if r.Host != host || r.TLS == nil || r.TLS.Version != tls.VersionTLS13 || r.TLS.ServerName != sni || (r.ProtoMajor == 2) != opt.h2 {
					t.Error("unexpected tunneled Host, SNI or protocol")
				}
				if opt.mtls {
					if len(r.Header.Values("Authorization")) != 0 || len(r.TLS.PeerCertificates) == 0 || !bytes.Equal(r.TLS.PeerCertificates[0].Raw, id.leaf) {
						t.Error("wrong tunneled client identity")
					}
				} else if v := r.Header.Values("Authorization"); len(v) != 1 || v[0] != "Bearer "+bearer {
					t.Error("missing or wrong inner credential")
				}
				handler.ServeHTTP(w, r)
			})
			s.StartTLS()
			response := success
			valid := opt.failure == ""
			if !valid {
				response = strings.ReplaceAll(opt.failure, "ORIGIN", s.URL)
				if response == "stall" {
					response = ""
				}
			} else if socks {
				response = socksBoundReply(opt.variant)
			} else if opt.variant == "http10" {
				response = "HTTP/1.0 200 Tunnel\r\nContent-Length: 0\r\n\r\n"
			}
			var tlsFlags []string
			if secure {
				f.outer, tlsFlags, caFile = newHTTPSProxyPeer(t, opt.variant, opt.proxyName, cert, caFile)
			}
			f.proxy = newTunnelProxy(t, origin, scheme, authority, response, opt.decoded, valid, f.outer)
			proxy := f.proxy.endpoint
			if authenticated {
				proxy = scheme + opt.userinfo + "@" + strings.TrimPrefix(proxy, scheme)
			}
			cluster := object{"server": "https://" + host + opt.prefix, "certificate-authority": caFile, "proxy-url": proxy}
			if opt.override != "" {
				cluster["tls-server-name"] = opt.override
			}
			endpoint := "kubeconfig"
			flags := []string{option}
			if authenticated {
				flags = append(flags, authFlag)
			}
			if opt.override != "" || opt.prefix != "" {
				flags = append(flags, "--kubeconfig-server-options")
			}
			if opt.h2 {
				flags = append(flags, "--http2")
			}
			switch opt.variant {
			case "without-proxy-auth":
				flags = []string{option}
			case "without-proxy":
				flags = []string{authFlag}
			case "duplicate-auth":
				flags = append(flags, authFlag)
			case "assigned-auth":
				flags = []string{option, authFlag + "=true"}
			case "missing-userinfo":
				cluster["proxy-url"] = f.proxy.endpoint
			case "without-flag":
				flags = nil
			case "assigned":
				flags = []string{option + "=true"}
			case "duplicate":
				flags = append(flags, option)
			case "direct":
				endpoint = s.URL
			case "missing-proxy":
				delete(cluster, "proxy-url")
			case "plaintext-api":
				cluster["server"] = "http://" + host
			case "proxy-https":
				cluster["proxy-url"] = "https://" + strings.TrimPrefix(proxy, scheme)
			case "socks5h":
				cluster["proxy-url"] = "socks5h://" + strings.TrimPrefix(proxy, scheme)
			case "userinfo":
				cluster["proxy-url"] = scheme + "name:" + detail + "@" + strings.TrimPrefix(proxy, scheme)
			case "empty-port":
				cluster["proxy-url"] = scheme + "127.0.0.1:"
			case "invalid-port":
				cluster["proxy-url"] = scheme + "127.0.0.1:65536"
			case "encoded":
				cluster["proxy-url"] = strings.Replace(proxy, "127", "%31%32%37", 1)
			case "empty":
				cluster["proxy-url"] = ""
			case "malformed":
				cluster["proxy-url"] = true
			case "path", "slash", "query", "fragment", "control":
				cluster["proxy-url"] = proxy + map[string]string{"path": "/path", "slash": "/", "query": "?id=" + detail, "fragment": "#x", "control": "\r\n"}[opt.variant]
			case "http-with-proxy-ca", "socks-with-proxy-ca":
				other := "http://"
				if opt.variant == "socks-with-proxy-ca" {
					other = "socks5://"
				}
				cluster["proxy-url"] = other + strings.TrimPrefix(proxy, scheme)
			}
			flags = append(flags, tlsFlags...)
			cfg := object{"apiVersion": "v1", "kind": "Config", "current-context": "dev",
				"contexts": []object{{"name": "dev", "context": object{"cluster": "api", "user": "demo"}}},
				"clusters": []object{{"name": "api", "cluster": cluster}},
				"users":    []object{{"name": "demo", "user": user}}}
			if opt.split {
				if authenticated {
					// The selected cluster alone supplies CONNECT credentials, even
					// with a different default context and merged input files.
					other := object{"server": cluster["server"], "certificate-authority": caFile,
						"proxy-url": scheme + "other:" + inactive + "@" + strings.TrimPrefix(f.proxy.endpoint, scheme)}
					cfg["current-context"] = "other"
					cfg["contexts"] = append(cfg["contexts"].([]object), object{"name": "other", "context": object{"cluster": "other", "user": "demo"}})
					cfg["clusters"] = append([]object{{"name": "other", "cluster": other}}, cfg["clusters"].([]object)...)
					flags = append(flags, "--context=dev")
				}
				part := object{"apiVersion": "v1", "kind": "Config", "clusters": cfg["clusters"]}
				delete(cfg, "clusters")
				flags = append(flags, "--kubeconfig-list="+config("base", cfg)+":"+config("cluster", part))
			} else if endpoint == "kubeconfig" {
				flags = append(flags, "--kubeconfig="+config("base", cfg))
			} else {
				flags = append(flags, ca)
			}
			args := append([]string{"client", endpoint, "get"}, strings.Fields(personArgs)...)
			args = append(args, "--name=kai", "--status-json")
			if opt.manager {
				l := loopback(t)
				defer l.Close()
				f.metrics = l.Addr().String()
				args = []string{"manager", endpoint, devController, "--watch", metricsFlag + f.metrics}
			}
			env := []string{"PATH=", "HOME=" + home, "KUBECONFIG=" + filepath.Join(home, "unused"), "NO_PROXY=*"}
			return append(args, flags...), env
		})
		t.Cleanup(func() {
			if releaseInner != nil {
				close(releaseInner)
			}
			// Wait for process exit before inspecting output. The standard fixture
			// also owns cleanup of held server handlers on failure.
			select {
			case <-a.exited:
				checkLeaks(a.output)
				if bytes.Contains(a.output, []byte(fixtureSecret)) || bytes.Contains(a.output, []byte(detail)) || bytes.Contains(a.output, []byte("PRIVATE KEY")) {
					t.Error("sensitive proxy detail in output")
				}
			default:
			}
			rejected := opt.failure != "" || (f.outer != nil && f.outer.reject)
			if rejected && originConns.Load() != 0 {
				t.Error("direct origin connection after failed CONNECT")
			}
			if !rejected && originConns.Load() != f.proxy.calls.Load() {
				t.Error("connection bypassed configured proxy")
			}
			if (opt.variant == "untrusted" || opt.variant == "wrong-san" || opt.variant == "inner-proxy-trust") && clientCerts.Load() != 0 {
				t.Error("identity sent to unverified server")
			}
		})
		return f
	}

	successful := map[string]settings{
		"dns-default-port": {target: targetDNS},
		"merged-config":    {target: targetDNS + ":6443", split: true},
		"ipv6-tls-name":    {target: "[::1]:6443", override: tlsName},
		"mutual-tls":       {target: targetDNS + ":8443", mtls: true},
		"h2-mutual-tls":    {target: targetDNS, h2: true, mtls: true, split: true, override: tlsName, prefix: prefix},
	}
	if socks {
		successful["ipv4"] = settings{variant: "bound-dns"}
		successful["ipv6-bound"] = settings{target: targetDNS, variant: "bound-ipv6"}
	} else {
		successful["http10"] = settings{target: targetDNS, variant: "http10"}
	}
	if secure {
		successful["distinct-names"] = settings{target: targetDNS, override: tlsName, proxyName: "proxy.example.test", h2: true, prefix: prefix, split: true}
		successful["explicit-ip"] = settings{target: targetDNS, proxyName: "127.0.0.1"}
		successful["no-alpn"] = settings{target: targetDNS, variant: "no-alpn"}
		successful["large-nested"] = settings{target: targetDNS, override: tlsName, proxyName: "proxy.example.test", h2: true, mtls: true, variant: "large-nested"}
		successful["ca-bundle"] = settings{target: targetDNS, variant: "ca-bundle"}
		successful["ca-at-limit"] = settings{target: targetDNS, variant: "ca-at-limit"}
		successful["anonymous-outer-tls"] = settings{target: targetDNS, mtls: true, h2: true, proxyName: "proxy.example.test", variant: "proxy-requests-client-identity"}
	}
	if authenticated {
		literal := proxyUser + "!$&'()*+,;=:" + proxyPass + ":a:b"
		successful["literal"] = settings{userinfo: literal, decoded: literal}
		limit := 256
		if socks {
			limit = 255
		}
		suffix := strings.Repeat("u", limit%2) + ":" + strings.Repeat("B", limit)
		successful["max-length"] = settings{
			userinfo: strings.Repeat("%C3%A9", limit/2) + suffix,
			decoded:  strings.Repeat("é", limit/2) + suffix,
		}
	}
	for name, opts := range successful {
		t.Run(name, func(t *testing.T) {
			f := start(t, opts)
			d := f.expect("GET", opts.prefix+discovery, nil)
			if !opts.h2 {
				d.ResponseWriter.Header().Set("Connection", "close")
			}
			io.WriteString(d.ResponseWriter, groupDiscovery)
			close(d.done)
			p := ownerRoot("kai")
			if opts.variant == "large-nested" {
				// Span multiple TLS records in both layers and exceed the
				// HTTP/2 stream's initial flow control window.
				p["spec"].(object)["padding"] = strings.Repeat("x", 1200000)
			}
			f.get("kai").ok(p)
			f.finish(false)
			want, _ := json.Marshal(p)
			checkClientJSON(t, f.output, string(want))
			n := f.proxy.calls.Load()
			if n < 1 || !opts.h2 && n != 2 {
				t.Fatalf("expected a tunnel on every connection, saw %d", n)
			}
		})
	}
	for _, h2 := range []bool{false, true} {
		name := "http1"
		if h2 {
			name = "http2"
		}
		t.Run("manager-"+name, func(t *testing.T) {
			f := start(t, settings{manager: true, h2: h2, override: tlsName, target: targetDNS, prefix: prefix})
			f.discover(prefix+discovery, groupDiscovery, prefix+people)
			f.page("").ok(personList("1"))
			watch := f.watch("1")
			p := repairTarget("dev")
			watch.sendEvent("ADDED", p)
			f.get("kai").ok(p)
			f.patch("kai", "2", object{key: privateMessage}).ok(p)
			// Expose only the configured API authority, omitting the CONNECT
			// endpoint, implicit :443 and TLS name.
			checkRESTCounts(t, f.metrics, restCounts{{"200", targetDNS, "GET"}: 4, {"200", targetDNS, "PATCH"}: 1})
			if authenticated {
				r := readRuntimeMetrics(f.metrics)
				if r.err != nil {
					t.Fatal(r.err)
				}
				f.checkLeaks(r.body)
			}
			stopManager(f.reconcileAPI, syscall.SIGTERM, watch)
			if f.proxy.calls.Load() == 0 {
				t.Fatal("no CONNECT for manager")
			}
		})
	}
	t.Run("cancel-pending", func(t *testing.T) {
		f := start(t, settings{failure: "stall", manager: true})
		select {
		case <-f.proxy.connected:
		case <-time.After(3 * time.Second):
			t.Fatal("no CONNECT")
		}
		begin := time.Now()
		stopManager(f.reconcileAPI, syscall.SIGTERM)
		checkDelay(t, begin, 0, 2*time.Second)
	})
	if socks && authenticated {
		t.Run("silent-peer-timeout", func(t *testing.T) {
			f := start(t, settings{failure: "stall"})
			select {
			case <-f.proxy.connected:
			case <-time.After(3 * time.Second):
				t.Fatal("no SOCKS5 CONNECT")
			}
			begin := time.Now()
			select {
			case <-f.exited:
			case <-time.After(13 * time.Second):
				t.Fatal("proxy handshake exceeded request deadline")
			}
			f.finish(true)
			checkDelay(t, begin, 9*time.Second, 13*time.Second)
			if f.proxy.calls.Load() != 1 {
				t.Fatal("unexpected proxy retry")
			}
		})
	}
	for _, v := range []string{"wrong-san", "untrusted"} {
		t.Run("verify-"+v, func(t *testing.T) {
			f := start(t, settings{mtls: true, variant: v})
			f.finish(true)
			if f.proxy.calls.Load() != 1 {
				t.Fatal("expected one verified tunnel attempt")
			}
		})
	}
	if secure {
		if authenticated {
			t.Run("silent-proxy-tls", func(t *testing.T) {
				t.Parallel()
				f := start(t, settings{variant: "outer-stall"})
				select {
				case <-f.outer.hello:
				case <-time.After(3 * time.Second):
					t.Fatal("proxy TLS handshake did not start")
				}
				begin := time.Now()
				select {
				case <-f.exited:
				case <-time.After(13 * time.Second):
					t.Fatal("proxy TLS handshake exceeded the request deadline")
				}
				f.finish(true)
				checkDelay(t, begin, 9*time.Second, 13*time.Second)
				if f.proxy.calls.Load() != 1 {
					t.Fatal("unexpected proxy retry")
				}
			})
		}
		for _, v := range []string{"outer-untrusted", "outer-wrong-san", "outer-api-trust", "outer-tls12", "outer-abort", "outer-requires-client-identity", "inner-proxy-trust"} {
			t.Run(v, func(t *testing.T) {
				f := start(t, settings{mtls: true, h2: true, variant: v})
				f.finish(true)
				if f.proxy.calls.Load() != 1 {
					t.Fatal("expected exactly one TLS tunnel attempt")
				}
				select {
				case <-f.outer.hello:
				default:
					t.Fatal("no TLS ClientHello at proxy")
				}
				if len(bytes.TrimSpace(f.output)) == 0 || json.Valid(bytes.TrimSpace(f.output)) {
					t.Fatal("expected a local TLS diagnostic")
				}
			})
		}
		for _, stage := range []string{"outer", "inner"} {
			t.Run("cancel-"+stage+"-handshake", func(t *testing.T) {
				f := start(t, settings{manager: true, variant: stage + "-stall"})
				hello := f.outer.hello
				if stage == "inner" {
					hello = f.innerHello
				}
				select {
				case <-hello:
				case <-time.After(3 * time.Second):
					t.Fatalf("%s TLS handshake did not start", stage)
				}
				begin := time.Now()
				stopManager(f.reconcileAPI, syscall.SIGTERM)
				checkDelay(t, begin, 0, 2*time.Second)
			})
		}
	}
	failures := map[string]string{
		"auth":             "HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"" + detail + "\"\r\n\r\n" + detail,
		"redirect":         "HTTP/1.1 302 Found\r\nLocation: ORIGIN/" + detail + "\r\n\r\n",
		"denied":           "HTTP/1.1 403 " + detail + "\r\n\r\n" + detail,
		"not-200":          "HTTP/1.1 201 Created\r\n\r\n",
		"invalid-version":  "HTTP/2 200 OK\r\n\r\n",
		"invalid-status":   "HTTP/1.1 200bad\r\n\r\n",
		"malformed":        "HTTP/1.1 200 OK\r\ninvalid\r\n\r\n",
		"length":           "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx",
		"duplicate-length": "HTTP/1.1 200 OK\r\nContent-Length: 0\r\ncontent-length: 0\r\n\r\n",
		"transfer":         "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n",
		"upgrade":          "HTTP/1.1 200 OK\r\nUpgrade: h2c\r\n\r\n",
		"connection-close": "HTTP/1.1 200 OK\r\nConnection: keep-alive, close\r\n\r\n",
		"bare-lf":          "HTTP/1.1 200 OK\n\n",
		"oversized":        "HTTP/1.1 200 OK\r\nX-Long: " + strings.Repeat("x", 65536) + "\r\n\r\n",
	}
	if socks {
		failures = socksFailures(authenticated)
	}
	for name, response := range failures {
		t.Run("reply-"+name, func(t *testing.T) {
			// The configured API is fully reachable directly here. Any direct
			// fallback would therefore be caught at the origin listener.
			f := start(t, settings{failure: response})
			f.finish(true)
			if n := f.proxy.calls.Load(); n != 1 {
				t.Fatalf("expected exactly one CONNECT, got %d", n)
			}
			if len(bytes.TrimSpace(f.output)) == 0 || json.Valid(bytes.TrimSpace(f.output)) {
				t.Fatal("proxy failure should be a local diagnostic, not a Kubernetes Status")
			}
		})
	}
	// socks5 is now supported. The distinct socks5h scheme stays invalid.
	invalid := []string{"without-flag", "assigned", "duplicate", "direct", "missing-proxy", "plaintext-api", "proxy-https", "socks5h", "userinfo", "empty-port", "invalid-port", "encoded", "empty", "malformed", "path", "slash", "query", "fragment", "control"}
	if secure {
		invalid = append(invalid, "no-proxy-ca", "missing-ca-path", "empty-ca-path", "directory-proxy-ca", "ca-malformed", "ca-empty", "ca-too-large",
			"duplicate-proxy-ca", "duplicate-proxy-name", "bare-proxy-name", "empty-proxy-name", "port-proxy-name", "wildcard-proxy-name", "trailing-dot-proxy-name", "http-with-proxy-ca", "socks-with-proxy-ca")
	}
	if authenticated {
		invalid = append(invalid, "without-proxy-auth", "without-proxy", "duplicate-auth", "assigned-auth", "missing-userinfo")
		badCredentials := map[string]string{
			"empty-userinfo": "", "empty-username": ":" + proxyPass, "empty-password": proxyUser + ":",
			"missing-colon": proxyUser, "escaped-delimiter": proxyUser + "%3A" + proxyPass,
			"username-colon": proxyUser + "%3afoo:" + proxyPass, "multiple-at": proxyUser + ":literal@domain",
			"raw-unicode": proxyUser + ":é", "raw-space": proxyUser + ":x y", "invalid-escape": proxyUser + ":%GG",
			"short-escape": proxyUser + ":%A", "bad-utf8": proxyUser + ":%C3%28", "nul": proxyUser + ":%00",
			"c1-control": proxyUser + ":%C2%85", "del": proxyUser + ":%7F", "username-control": "%0D%0A:" + proxyPass,
			"user-bytes":     strings.Repeat("%C3%A9", 128) + "x:" + proxyPass,
			"password-bytes": proxyUser + ":" + strings.Repeat("b", 257),
		}
		if socks {
			badCredentials["user-256"] = strings.Repeat("%C3%A9", 128) + ":" + proxyPass
			badCredentials["password-256"] = proxyUser + ":" + strings.Repeat("A", 256)
		}
		for name, raw := range badCredentials {
			t.Run("invalid-"+name, func(t *testing.T) {
				f := start(t, settings{variant: "invalid-userinfo", userinfo: raw})
				f.finish(true)
				if f.proxy.calls.Load() != 0 {
					t.Fatal("invalid credentials contacted the proxy")
				}
			})
		}
	}
	for _, variant := range invalid {
		t.Run("invalid-"+variant, func(t *testing.T) {
			f := start(t, settings{variant: variant})
			f.finish(true)
			if f.proxy.calls.Load() != 0 {
				t.Fatal("invalid options contacted the proxy")
			}
		})
	}
}
