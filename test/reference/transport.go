package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"syscall"
)

type apiClient struct {
	warnings          *apiWarningSink
	subjectIdentity   [sha256.Size]byte
	watchRetries      int
	maxRetries        int
	rate              *apiRate
	rest              *restClientMetrics
	clientIdentity    [sha256.Size]byte
	clientSource      identitySource
	http2             bool
	refreshOnMiss     bool
	listPageSize      int             // Applies only to controller snapshots, including dynamic subscriptions.
	discovered        *discoveryCache // Only worker clients retain discovery across operations.
	token             string          // Loaded identity for comparing informer sources across registrations.
	caIdentity        [sha256.Size]byte
	caFile, tokenFile string
	base              string
	serverName        string // Verified peer, which may differ from the dial authority.
	proxy             string // Explicit proxy authority only, never proxy credentials.
	proxyIdentity     [sha256.Size]byte
	http              *http.Client
}

type authenticated struct {
	*http.Transport
	tokenFile, token string
}

func (a authenticated) RoundTrip(req *http.Request) (*http.Response, error) {
	// Kubelet rotates projected tokens by replacing a symlink. Reopen
	// the named file on every request, including keep-alive connections.
	token := a.token
	if a.tokenFile != "" {
		current, err := loadBearerToken(a.tokenFile)
		if err != nil {
			if req.Body != nil {
				req.Body.Close()
			}
			return nil, err
		}
		token = current
	}
	r := req.Clone(req.Context())
	r.Header.Set("Authorization", "Bearer "+token)
	return a.Transport.RoundTrip(r)
}

func credentialFile(path string, limit int64) ([]byte, error) {
	// A nonblocking open also lets us reject FIFOs without hanging.
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
		return nil, fmt.Errorf("expected a regular credential file of at most %d bytes", limit)
	}
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil || int64(len(data)) > limit {
		return nil, fmt.Errorf("cannot read credential file within %d bytes", limit)
	}
	return data, nil
}

func loadBearerToken(path string) (string, error) {
	body, err := credentialFile(path, 64*1024)
	if err != nil {
		return "", err
	}
	// Trim only ASCII transport whitespace. Unicode spaces and vertical
	// tabs must not turn otherwise invalid credentials into valid ones.
	token := strings.Trim(string(body), " \t\n\f\r")
	if !validBearerToken(token) {
		return "", fmt.Errorf("invalid bearer token")
	}
	return token, nil
}

func validBearerToken(token string) bool {
	return token != "" && strings.IndexFunc(token, func(ch rune) bool { return ch < 33 || ch > 126 }) < 0
}

// Only an explicit HTTPS endpoint may receive credentials. Plain HTTP is
// reserved for numeric ports on the loopback test server.
func newAPIClient(endpoint, caFile, tokenFile string) (*apiClient, error) {
	return newConfiguredClient(connectionConfig{endpoint: endpoint, caFile: caFile, tokenFile: tokenFile})
}

func newConfiguredClient(config connectionConfig) (*apiClient, error) {
	if config.proxyBasic != "" && config.proxy == "" ||
		strings.HasPrefix(config.proxy, "https://") != (config.proxyCAFile != "") ||
		config.proxyServerName != "" && config.proxyCAFile == "" {
		return nil, errKubeconfig
	}
	endpoint, caFile, tokenFile := config.endpoint, config.caFile, config.tokenFile
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.MaxIdleConnsPerHost = 32 // Keep one idle connection per possible worker.
	transport.ResponseHeaderTimeout = requestTimeout
	transport.Protocols = &http.Protocols{}
	transport.Protocols.SetHTTP1(!config.http2)
	transport.Protocols.SetHTTP2(config.http2)
	transport.ForceAttemptHTTP2 = false
	transport.TLSNextProto = nil
	c := &apiClient{http2: config.http2, http: &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	if port, err := strconv.ParseUint(endpoint, 10, 16); err == nil && port != 0 {
		if config.identity != nil {
			return nil, errIdentity
		}
		if config.http2 {
			return nil, fmt.Errorf("HTTP/2 requires verified HTTPS")
		}
		if config.subject != nil || caFile != "" || tokenFile != "" || config.token != "" || len(config.caData) > 0 || config.basePath != "" || config.serverName != "" || config.proxy != "" {
			return nil, fmt.Errorf("credentials require HTTPS")
		}
		c.base = fmt.Sprintf("http://127.0.0.1:%d", port)
		return c, nil
	}
	u, err := url.Parse(endpoint)
	if err != nil || !strings.HasPrefix(endpoint, "https://") || u.Hostname() == "" || u.User != nil || u.Path != "" || strings.ContainsAny(endpoint, "?#%") || strings.HasSuffix(endpoint, ":") {
		return nil, fmt.Errorf("expected PORT or https://HOST[:PORT]")
	}
	if p := u.Port(); p != "" {
		if port, err := strconv.ParseUint(p, 10, 16); err != nil || port == 0 {
			return nil, fmt.Errorf("invalid HTTPS port")
		}
	}
	pem := config.caData
	if caFile == "" && len(pem) == 0 {
		return nil, fmt.Errorf("--ca-file is required for HTTPS")
	}
	if caFile != "" {
		pem, err = credentialFile(caFile, 4*1024*1024)
		if err != nil {
			return nil, err
		}
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("invalid CA bundle")
	}
	transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13, ServerName: config.serverName}
	if config.http2 {
		// Advertise only h2 via net/http.Protocols. Some TLS peers omit ALPN
		// altogether. Reject them during the handshake, before writing headers.
		transport.TLSClientConfig.VerifyConnection = func(state tls.ConnectionState) error {
			if state.NegotiatedProtocol != "h2" {
				return fmt.Errorf("server did not negotiate HTTP/2")
			}
			return nil
		}
	}
	if config.proxy != "" {
		if !kubeServer(endpoint) {
			return nil, errKubeconfig
		}
		c.proxy = config.proxy
		var outer *tls.Config
		if config.proxyCAFile != "" {
			// Never clone the API TLS config here. Its roots, credentials and
			// protocol choices are private to the connection inside CONNECT.
			address, err := url.Parse(config.proxy)
			if err != nil || !kubeServer(config.proxy) {
				return nil, errKubeconfig
			}
			peer := config.proxyServerName
			if peer == "" {
				peer = strings.ToLower(address.Hostname())
			}
			trust, err := credentialFile(config.proxyCAFile, 4<<20)
			pool := x509.NewCertPool()
			if err != nil || !pool.AppendCertsFromPEM(trust) {
				return nil, errKubeconfig
			}
			outer = &tls.Config{RootCAs: pool, ServerName: peer, MinVersion: tls.VersionTLS13, NextProtos: []string{"http/1.1"}}
			digest := sha256.Sum256(trust)
			c.proxyIdentity = sha256.Sum256([]byte(peer + "\x00" + string(digest[:]) + config.proxyBasic))
		} else if config.proxyBasic != "" {
			c.proxyIdentity = sha256.Sum256([]byte(config.proxyBasic))
		}
		transport.DialContext = proxyConnectDialer(config.proxy, config.proxyBasic, u, outer)
	}
	c.serverName = config.serverName
	if c.serverName == "" {
		c.serverName = strings.ToLower(u.Hostname())
	}
	if config.proxyCAFile != "" && config.identity == nil {
		// Certificate-authenticated clients install their own timed dialer below.
		api := transport.TLSClientConfig.Clone()
		api.ServerName, api.NextProtos = c.serverName, []string{"http/1.1"}
		if config.http2 {
			api.NextProtos = []string{"h2"}
		}
		dial := transport.DialContext
		transport.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			ctx, cancel := context.WithTimeout(ctx, requestTimeout)
			defer cancel()
			return dialInsideTunnel(ctx, dial, network, addr, api)
		}
	}
	if config.identity != nil {
		if tokenFile != "" || config.token != "" {
			return nil, errIdentity
		}
		c.clientIdentity = config.identity.fingerprint
		c.clientSource = config.identity.source
		if config.identity.source.refresh > 0 {
			c.http.Transport = newCertificatePool(transport, config.identity, c.serverName, config.http2, config.proxy != "")
		} else {
			config.identity.configure(transport, c.serverName, config.http2, config.proxy != "", nil)
		}
	}
	c.base = endpoint + config.basePath
	c.caFile, c.tokenFile = caFile, tokenFile
	c.caIdentity = sha256.Sum256(pem)
	c.token = config.token
	if tokenFile != "" {
		token, err := loadBearerToken(tokenFile)
		if err != nil {
			return nil, err
		}
		c.token = token
	}
	if c.token != "" {
		c.http.Transport = authenticated{Transport: transport, tokenFile: tokenFile, token: config.token}
	}
	if config.subject != nil {
		if c.token == "" && config.identity == nil {
			return nil, errKubeconfig
		}
		c.subjectIdentity = config.subject.digest
		c.http.Transport = withSubject(c.http.Transport, config.subject)
	}
	return c, nil
}
