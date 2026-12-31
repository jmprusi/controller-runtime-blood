package main

import (
	"crypto/tls"
	"fmt"
	"time"
)

// MetricsTLS secures a dedicated loopback metrics listener. The zero value
// preserves plaintext serving. Only the serving pair is eligible for reload.
type MetricsTLS struct {
	CertFile, KeyFile string
	ClientCAFile      string // Nonempty requires a client certificate under these startup-pinned roots.
	ReloadInterval    time.Duration
}

// Addresses are canonicalized by listenAddress before this check.
func (s MetricsTLS) tlsConfig(probes, metrics string, reads *certificateReads) (*tls.Config, error) {
	if s == (MetricsTLS{}) {
		return nil, nil
	}
	if s.CertFile == "" || s.KeyFile == "" || metrics == "" || probes == metrics {
		return nil, fmt.Errorf("metrics TLS requires a certificate, key and dedicated metrics address")
	}
	config, err := (WebhookServer{
		Address: metrics, CertFile: s.CertFile, KeyFile: s.KeyFile,
		ClientCAFile: s.ClientCAFile, ReloadInterval: s.ReloadInterval,
	}).tlsConfig(reads)
	if err != nil {
		return nil, fmt.Errorf("unable to configure metrics TLS")
	}
	// A scraper reusing its TLS client must still see a rotated identity.
	config.SessionTicketsDisabled = true
	return config, nil
}
