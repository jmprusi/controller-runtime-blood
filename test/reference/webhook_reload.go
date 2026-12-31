package main

import (
	"crypto/tls"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Reopen the configured paths, including projected Secret symlinks. A
// replacement is only published after both regular files have been read
// and the library has checked the private key against the certificate.
func (s WebhookServer) loadIdentity() (*tls.Certificate, error) {
	cert, err := credentialFile(s.CertFile, 4<<20)
	if err != nil {
		return nil, err
	}
	key, err := credentialFile(s.KeyFile, 4<<20)
	if err != nil {
		return nil, err
	}
	defer clear(key)
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		return nil, err
	}
	if s.ServiceName != "" {
		if err := s.verifyService(&pair); err != nil {
			return nil, err
		}
	}
	return &pair, nil
}

func (s WebhookServer) tlsConfig(reads *certificateReads) (*tls.Config, error) {
	if err := s.validateService(); err != nil {
		return nil, err
	}
	if s.ReloadInterval < 0 || s.ReloadInterval > 24*time.Hour ||
		s.ReloadInterval > 0 && s.ReloadInterval < time.Millisecond {
		return nil, fmt.Errorf("expected a TLS reload interval from 1ms to 24h")
	}
	active, err := reads.load(s)
	if err != nil {
		return nil, fmt.Errorf("unable to load webhook TLS certificate and key")
	}
	config := &tls.Config{
		NextProtos: []string{"http/1.1"},
		MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13,
	}
	if s.ServiceName != "" {
		// With no SNI the single identity is served. A client that names
		// another host must never receive it via a default fallback.
		config.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			if name := hello.ServerName; name != "" && (len(name) != len(s.ServiceName) || !strings.EqualFold(name, s.ServiceName)) {
				return nil, fmt.Errorf("unrecognized webhook service name")
			}
			return nil, nil
		}
		config.SessionTicketsDisabled = true
	}
	if err := s.requireWebhookClient(config); err != nil {
		return nil, err
	}
	if s.ReloadInterval == 0 {
		config.Certificates = []tls.Certificate{*active}
		return config, nil
	}
	// Leave Certificates empty so clients without SNI also use the callback.
	// Each handshake holds an immutable reference. Other workers can use
	// the current pair while one worker checks the projected files.
	var mu sync.Mutex
	next := time.Now().Add(s.ReloadInterval)
	loading := false
	config.GetCertificate = func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
		mu.Lock()
		if !loading && !time.Now().Before(next) {
			loading = true
			mu.Unlock()
			updated, err := reads.load(s)
			mu.Lock()
			if err == nil {
				active = updated
			}
			next = time.Now().Add(s.ReloadInterval)
			loading = false
		}
		selected := active
		mu.Unlock()
		return selected, nil
	}
	return config, nil
}
