package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"
)

// Reuse the kubeconfig authority grammar. A proxy URL has no path at
// all, including a trailing slash. No userinfo or encoded authority.
func kubeProxy(raw string) (string, error) {
	scheme, host, ok := strings.Cut(raw, "://")
	if !ok || (scheme != "http" && scheme != "https" && scheme != "socks5") || !kubeServer("https://"+host) {
		return "", errKubeconfig
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", errKubeconfig
	}
	// Keep the protocol in the connection and informer identity. Existing
	// HTTP proxies are represented by their bare authority.
	if scheme == "https" {
		if u.Port() == "" {
			host += ":443"
		}
		return "https://" + host, nil
	}
	if scheme == "socks5" {
		if u.Port() == "" {
			host += ":1080"
		}
		return "socks5://" + host, nil
	}
	if u.Port() == "" {
		return host + ":80", nil
	}
	return host, nil
}

// Decode userinfo as URL components, never as form fields: '+' is literal.
// Validate before constructing a header and never return parser errors that
// may contain input bytes. A colon is only data after the first delimiter.
func proxyComponent(raw string, user bool) (string, bool) {
	if len(raw) == 0 || len(raw) > 3*256 {
		return "", false
	}
	for _, c := range raw {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
			strings.ContainsRune("-._~!$&'()*+,;=%", c) || !user && c == ':') {
			return "", false
		}
	}
	value, err := url.PathUnescape(raw)
	if err != nil || len(value) > 256 || !utf8.ValidString(value) {
		return "", false
	}
	for _, c := range value {
		if c < 0x20 || c >= 0x7f && c <= 0x9f || user && c == ':' {
			return "", false
		}
	}
	return value, true
}

func selectedProxy(raw string, auth bool) (authority, basic string, err error) {
	if !auth {
		authority, err = kubeProxy(raw)
		return
	}
	scheme, rest, ok := strings.Cut(raw, "://")
	info, host, at := strings.Cut(rest, "@")
	user, pass, colon := strings.Cut(info, ":")
	if !ok || !at || !colon || strings.Contains(host, "@") {
		return "", "", errKubeconfig
	}
	authority, err = kubeProxy(scheme + "://" + host)
	if err != nil {
		return "", "", errKubeconfig
	}
	username, userOK := proxyComponent(user, true)
	password, passOK := proxyComponent(pass, false)
	if !userOK || !passOK || (scheme == "socks5" && (len(username) > 255 || len(password) > 255)) {
		return "", "", errKubeconfig
	}
	return authority, base64.StdEncoding.EncodeToString([]byte(username + ":" + password)), nil
}

var errProxyConnect = errors.New("kubeconfig proxy CONNECT failed")

// Both handshakes share the setup budget. The TLS client here is always
// the Kubernetes client, layered over a fully negotiated CONNECT tunnel.
func dialInsideTunnel(ctx context.Context, dial func(context.Context, string, string) (net.Conn, error), network, addr string, api *tls.Config) (net.Conn, error) {
	conn, err := dial(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	secure := tls.Client(conn, api)
	if err := secure.HandshakeContext(ctx); err != nil {
		conn.Close()
		return nil, err
	}
	return secure, nil
}

// The configured authority is the only CONNECT target. Ignore net/http's
// derived address, never resolve the origin locally, and keep the optional
// proxy credential on this handshake alone. Origin auth stays inside TLS.
func proxyConnectDialer(proxy, basic string, origin *url.URL, outer *tls.Config) func(context.Context, string, string) (net.Conn, error) {
	if address, socks := strings.CutPrefix(proxy, "socks5://"); socks {
		target := socksTarget(origin)
		return tunnelDialer(address, nil, func(conn net.Conn) bool { return socksHandshake(conn, target, basic) })
	}
	target := origin.Host
	if origin.Port() == "" {
		target += ":443"
	}
	request := "CONNECT " + target + " HTTP/1.1\r\nHost: " + target + "\r\n"
	if basic != "" {
		request += "Proxy-Authorization: Basic " + basic + "\r\n"
	}
	request += "\r\n"
	return tunnelDialer(strings.TrimPrefix(proxy, "https://"), outer, func(conn net.Conn) bool {
		_, err := io.WriteString(conn, request)
		return err == nil && validConnectReply(bufio.NewReaderSize(conn, 64<<10))
	})
}

func tunnelDialer(proxy string, outer *tls.Config, handshake func(net.Conn) bool) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, _, _ string) (net.Conn, error) {
		ctx, cancel := context.WithTimeout(ctx, requestTimeout)
		defer cancel()
		raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", proxy)
		if err != nil {
			return nil, errProxyConnect
		}
		stop := context.AfterFunc(ctx, func() { raw.Close() })
		defer stop()
		until, _ := ctx.Deadline()
		if raw.SetDeadline(until) != nil {
			raw.Close()
			return nil, errProxyConnect
		}
		conn := raw
		if outer != nil {
			secure := tls.Client(raw, outer)
			if err := secure.HandshakeContext(ctx); err != nil {
				raw.Close()
				return nil, errProxyConnect
			}
			// Only expose a byte stream. The origin performs its own TLS
			// negotiation, independently of the proxy's certificate and ALPN.
			conn = struct{ net.Conn }{secure}
		}
		if handshake(conn) && stop() && conn.SetDeadline(time.Time{}) == nil {
			return conn, nil
		}
		raw.Close()
		return nil, errProxyConnect
	}
}

// CONNECT has no response body. Reject unsolicited bytes, ambiguous
// framing and malformed lines without including proxy text in errors.
func validConnectReply(in *bufio.Reader) bool {
	left := 64 << 10
	length := false
	for first := true; ; first = false {
		raw, err := in.ReadSlice('\n')
		left -= len(raw)
		if err != nil || left < 0 || len(raw) < 2 || raw[len(raw)-2] != '\r' {
			return false
		}
		line := string(raw[:len(raw)-2])
		for _, ch := range []byte(line) {
			if ch != '\t' && (ch < ' ' || ch > '~') {
				return false
			}
		}
		if first {
			version, status, ok := strings.Cut(line, " ")
			code, _, _ := strings.Cut(status, " ")
			if !ok || version != "HTTP/1.1" && version != "HTTP/1.0" || code != "200" {
				return false
			}
			continue
		}
		if line == "" {
			return in.Buffered() == 0
		}
		key, value, ok := strings.Cut(line, ":")
		if !ok || key == "" {
			return false
		}
		for _, ch := range []byte(key) {
			if !(ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", rune(ch))) {
				return false
			}
		}
		switch strings.ToLower(key) {
		case "transfer-encoding", "upgrade":
			return false
		case "content-length":
			if length || strings.TrimSpace(value) != "0" {
				return false
			}
			length = true
		case "connection", "proxy-connection":
			for token := range strings.SplitSeq(value, ",") {
				if strings.EqualFold(strings.TrimSpace(token), "close") {
					return false
				}
			}
		}
	}
}
