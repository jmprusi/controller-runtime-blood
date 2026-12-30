package main

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"net"
	"net/http"
	"slices"
	"strings"
	"time"
)

const maxIdentityFile = 1 << 20

var errIdentity = errors.New("invalid or unsupported client certificate or private key")

// Include the original path pair and policy in source keys independently of
// the chain fingerprint. Two mounts can diverge after initial discovery.
type identitySource struct {
	files   clientFiles
	reload  bool
	refresh time.Duration
}

type clientIdentity struct {
	source              identitySource
	subject             [sha256.Size]byte
	certificate         tls.Certificate
	fingerprint         [sha256.Size]byte
	notBefore, notAfter time.Time
}

func (cfg *connectionConfig) withIdentity(files clientFiles) error {
	if files.cert == "" && files.key == "" {
		return nil
	}
	if files.cert == "" || files.key == "" || cfg.tokenFile != "" || cfg.token != "" ||
		cfg.identity != nil || !strings.HasPrefix(cfg.endpoint, "https://") {
		return errIdentity
	}
	id, err := files.load()
	if err != nil {
		return err
	}
	cfg.identity = id
	return nil
}

func (files clientFiles) load() (*clientIdentity, error) {
	cert, err := credentialFile(files.cert, maxIdentityFile)
	if err != nil {
		return nil, errIdentity
	}
	key, err := credentialFile(files.key, maxIdentityFile)
	if err != nil {
		return nil, errIdentity
	}
	defer clear(key)
	id, err := loadIdentity(cert, key, time.Now())
	if err != nil {
		return nil, err
	}
	id.source.files = files
	return id, nil
}

func (files clientFiles) connection(endpoint, ca, token string, selector Kubeconfig, reload bool, refresh time.Duration) (connectionConfig, error) {
	if refresh != 0 && (!reload || refresh < minCertificateRefresh || refresh > time.Hour) {
		return connectionConfig{}, errIdentity
	}
	if (files.cert != "" || files.key != "") && (endpoint == "kubeconfig" || ca == "" || token != "") {
		return connectionConfig{}, errIdentity
	}
	config, err := connectionFor(endpoint, ca, token, selector)
	if err != nil {
		return connectionConfig{}, err
	}
	if err = config.withIdentity(files); err != nil {
		return connectionConfig{}, err
	}
	if reload {
		id := config.identity
		if id == nil || id.source.files.cert == "" || id.source.files.key == "" {
			return connectionConfig{}, errIdentity
		}
		// Keep only public identity and the path pair. Even the first socket
		// checks the current files, with no fallback to the initial signer.
		id.source.reload = true
		id.source.refresh = refresh
		id.certificate = tls.Certificate{}
	}
	return config, nil
}

func (id *clientIdentity) current() (*clientIdentity, error) {
	if !id.source.reload {
		return id, nil
	}
	next, err := id.source.files.load()
	if err != nil || next.subject != id.subject {
		return nil, errIdentity
	}
	return next, nil
}

type clientFiles struct{ cert, key string }

func (cfg *connectionConfig) kubeIdentity(user kubeEntry) error {
	if len(user.kubeFields) != 2 {
		return errKubeconfig
	}
	cert, key := user.text("client-certificate"), user.text("client-key")
	if cert != "" && key != "" {
		return cfg.withIdentity(clientFiles{user.relative(cert), user.relative(key)})
	}
	decode := func(field string) ([]byte, error) {
		node := user.kubeFields[field]
		if node == nil || node.Tag != "!!str" {
			return nil, errKubeconfig
		}
		data, err := base64.StdEncoding.Strict().DecodeString(node.Value)
		if err != nil || len(data) == 0 || len(data) > maxIdentityFile {
			clear(data)
			return nil, errKubeconfig
		}
		return data, nil
	}
	chain, err := decode("client-certificate-data")
	if err != nil {
		return err
	}
	secret, err := decode("client-key-data")
	if err != nil {
		return err
	}
	defer clear(secret)
	cfg.identity, err = loadIdentity(chain, secret, time.Now())
	return err
}

// pem.Decode skips non-PEM text. Require one exact block at the current
// position and no headers, encrypted key wrappers or other discarded data.
func identityBlock(data []byte) (*pem.Block, []byte) {
	data = bytes.Trim(data, " \t\r\n")
	block, rest := pem.Decode(data)
	if block == nil || len(block.Headers) != 0 || !bytes.HasPrefix(data, []byte("-----BEGIN ")) ||
		bytes.Count(data[:len(data)-len(rest)], []byte("-----BEGIN ")) != 1 {
		return nil, nil
	}
	return block, bytes.Trim(rest, " \t\r\n")
}

func identitySigner(raw []byte) (crypto.Signer, error) {
	b, rest := identityBlock(raw)
	if b == nil || len(rest) != 0 {
		return nil, errIdentity
	}
	defer clear(b.Bytes)
	var key any
	var err error
	switch b.Type {
	case "RSA PRIVATE KEY":
		key, err = x509.ParsePKCS1PrivateKey(b.Bytes)
	case "EC PRIVATE KEY":
		key, err = x509.ParseECPrivateKey(b.Bytes)
	case "PRIVATE KEY":
		key, err = x509.ParsePKCS8PrivateKey(b.Bytes)
	default:
		return nil, errIdentity
	}
	if err != nil {
		return nil, errIdentity
	}
	switch key := key.(type) {
	case *ecdsa.PrivateKey:
		if key.Curve == elliptic.P256() || key.Curve == elliptic.P384() {
			return key, nil
		}
	case ed25519.PrivateKey:
		return key, nil
	case *rsa.PrivateKey:
		if len(key.Primes) == 2 && key.N.BitLen() >= 2048 && key.N.BitLen() <= 4096 {
			return key, nil
		}
	}
	return nil, errIdentity
}

func validClientUsage(cert *x509.Certificate, leaf bool) bool {
	usage := x509.KeyUsageCertSign
	if leaf {
		usage = x509.KeyUsageDigitalSignature
		if cert.IsCA || cert.KeyUsage&x509.KeyUsageCertSign != 0 {
			return false
		}
	}
	for _, ext := range cert.Extensions {
		switch {
		case ext.Id.Equal([]int{2, 5, 29, 15}):
			if cert.KeyUsage&usage == 0 {
				return false
			}
		case ext.Id.Equal([]int{2, 5, 29, 37}):
			if ext.Critical || !slices.Contains(cert.ExtKeyUsage, x509.ExtKeyUsageClientAuth) ||
				slices.Contains(cert.ExtKeyUsage, x509.ExtKeyUsageAny) {
				return false
			}
		}
	}
	return true
}

func loadIdentity(chain, secret []byte, now time.Time) (*clientIdentity, error) {
	if len(chain) == 0 || len(chain) > maxIdentityFile || len(secret) == 0 || len(secret) > maxIdentityFile {
		return nil, errIdentity
	}
	id := &clientIdentity{}
	public := sha256.New()
	size := 8
	var child *x509.Certificate
	for len(chain) > 0 {
		block, rest := identityBlock(chain)
		if block == nil || block.Type != "CERTIFICATE" || len(id.certificate.Certificate) >= 8 {
			return nil, errIdentity
		}
		size += 5 + len(block.Bytes)
		if size > 65536 {
			return nil, errIdentity
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil || now.Before(cert.NotBefore) || now.After(cert.NotAfter) || len(cert.UnhandledCriticalExtensions) > 0 {
			return nil, errIdentity
		}
		if child == nil {
			if !validClientUsage(cert, true) {
				return nil, errIdentity
			}
			id.certificate.Leaf = cert
			id.subject = sha256.Sum256(cert.RawSubject)
			id.notBefore, id.notAfter = cert.NotBefore, cert.NotAfter
		} else {
			if !cert.IsCA || !validClientUsage(cert, false) || !bytes.Equal(child.RawIssuer, cert.RawSubject) || child.CheckSignatureFrom(cert) != nil ||
				(cert.MaxPathLen >= 0 && len(id.certificate.Certificate)-1 > cert.MaxPathLen) {
				return nil, errIdentity
			}
			for _, seen := range id.certificate.Certificate {
				if bytes.Equal(seen, cert.Raw) {
					return nil, errIdentity
				}
			}
			if cert.NotBefore.After(id.notBefore) {
				id.notBefore = cert.NotBefore
			}
			if cert.NotAfter.Before(id.notAfter) {
				id.notAfter = cert.NotAfter
			}
		}
		id.certificate.Certificate = append(id.certificate.Certificate, cert.Raw)
		public.Write(cert.Raw)
		child, chain = cert, rest
	}
	signer, err := identitySigner(secret)
	if err != nil {
		return nil, err
	}
	key, ok := signer.Public().(interface{ Equal(crypto.PublicKey) bool })
	if !ok || !key.Equal(id.certificate.Leaf.PublicKey) {
		return nil, errIdentity
	}
	id.certificate.PrivateKey = signer
	copy(id.fingerprint[:], public.Sum(nil))
	return id, nil
}

// VerifyConnection runs before the TLS 1.3 client-certificate callback.
// A separate handshake per dial is necessary because an otherwise trusted
// server can omit CertificateRequest. No HTTP bytes are sent in that case.
func (id *clientIdentity) configure(t *http.Transport, serverName string, h2, proxied bool, observe func([sha256.Size]byte)) {
	base := t.TLSClientConfig.Clone()
	base.ServerName = serverName
	base.NextProtos = []string{"http/1.1"}
	if h2 {
		base.NextProtos = []string{"h2"}
	}
	dial := t.DialContext
	t.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		ctx, cancel := context.WithTimeout(ctx, requestTimeout)
		defer cancel()
		current, err := id.current()
		if err != nil {
			return nil, err
		}
		// tls.Conn retains cfg after the handshake. Drop the callback's
		// reference to the signer before returning a long-lived stream.
		defer func() { current = nil }()
		cfg := base.Clone()
		requested := false
		cfg.GetClientCertificate = func(info *tls.CertificateRequestInfo) (*tls.Certificate, error) {
			now := time.Now()
			if current == nil || now.Before(current.notBefore) || now.After(current.notAfter) || info.SupportsCertificate(&current.certificate) != nil {
				return nil, errIdentity
			}
			requested = true
			return &current.certificate, nil
		}
		var conn net.Conn
		if proxied {
			conn, err = dialInsideTunnel(ctx, dial, network, addr, cfg)
		} else {
			conn, err = (&tls.Dialer{Config: cfg}).DialContext(ctx, network, addr)
		}
		if err != nil {
			return nil, err
		}
		if !requested {
			conn.Close()
			return nil, errors.New("TLS server did not request a client certificate")
		}
		if observe != nil {
			observe(current.fingerprint)
		}
		return conn, nil
	}
}
