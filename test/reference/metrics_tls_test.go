package main

import (
	"strings"
	"testing"
	"time"
)

func TestMetricsTLSConfiguration(t *testing.T) {
	const addr = "127.0.0.1:8000"
	if cfg, err := (MetricsTLS{}).tlsConfig(addr, addr, nil); cfg != nil || err != nil {
		t.Fatal("plain shared listener unexpectedly required TLS")
	}
	m := Manager{}
	flags, err := managerFlags(&m, []string{
		"--metrics-bind-address=" + addr, "--metrics-tls-cert-file=test-cert",
		"--metrics-tls-key-file=test-key=private", "--metrics-client-ca-file=test-clients",
		"--metrics-tls-reload-ms=86400000", "--watch",
	})
	want := MetricsTLS{CertFile: "test-cert", KeyFile: "test-key=private", ClientCAFile: "test-clients", ReloadInterval: 24 * time.Hour}
	if err != nil || m.MetricsBindAddress != addr || m.MetricsTLS != want || len(flags) != 1 || flags[0] != "--watch" {
		t.Fatal("metrics options did not round-trip independently of controller flags")
	}
	for _, tt := range []struct {
		config          MetricsTLS
		probes, metrics string
	}{
		{want, addr, addr},
		{want, "", ""},
		{MetricsTLS{ClientCAFile: "test-clients"}, "", addr},
		{MetricsTLS{ReloadInterval: time.Second}, "", addr},
		{MetricsTLS{CertFile: "test-cert"}, "", addr},
		{MetricsTLS{KeyFile: "test-key=private"}, "", addr},
		{MetricsTLS{CertFile: "test-cert", KeyFile: "test-key=private", ReloadInterval: -1}, "", addr},
	} {
		cfg, err := tt.config.tlsConfig(tt.probes, tt.metrics, nil)
		if cfg != nil || err == nil || strings.Contains(err.Error(), "test-") {
			t.Fatal("metrics TLS configuration accepted invalid options or disclosed a path")
		}
	}
}
