package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestCertWatcherCounters(t *testing.T) {
	dir := t.TempDir()
	cert, key := filepath.Join(dir, "server.crt"), filepath.Join(dir, "server.key")
	issue := certificateFixture(t, cert, key)
	issue("initial")
	check := func(t *testing.T, reads *certificateReads, total, errors int) {
		t.Helper()
		var out strings.Builder
		(&lifecycle{certificates: reads}).metrics(&out)
		for _, name := range []string{"certwatcher_read_certificate_total", "certwatcher_read_certificate_errors_total"} {
			help, want := "Total number of certificate reads", total
			if strings.Contains(name, "errors") {
				help, want = "Total number of certificate read errors", errors
			}
			sample := fmt.Sprintf("# HELP %[1]s %[2]s\n# TYPE %[1]s counter\n%[1]s %[3]d\n", name, help, want)
			if strings.Count(out.String(), sample) != 1 {
				t.Fatalf("expected one %s sample at %d", name, want)
			}
		}
	}
	check(t, nil, 0, 0)
	reads := &certificateReads{}
	s := WebhookServer{CertFile: cert, KeyFile: key}
	if _, err := s.tlsConfig(reads); err != nil {
		t.Fatal(err)
	}
	check(t, reads, 0, 0)
	s.ReloadInterval = time.Second
	synctest.Test(t, func(t *testing.T) {
		webhook, err := s.tlsConfig(reads)
		if err != nil {
			t.Fatal(err)
		}
		metrics, err := (MetricsTLS{CertFile: cert, KeyFile: key, ReloadInterval: time.Second}).tlsConfig("", "127.0.0.1:8000", reads)
		if err != nil {
			t.Fatal(err)
		}
		old, err := webhook.GetCertificate(nil)
		if err != nil {
			t.Fatal(err)
		}
		for range 4 {
			if _, err := metrics.GetCertificate(nil); err != nil {
				t.Fatal(err)
			}
		}
		check(t, reads, 2, 0)
		time.Sleep(time.Second)
		if _, err := metrics.GetCertificate(nil); err != nil {
			t.Fatal(err)
		}
		check(t, reads, 3, 0)
		if err := os.Remove(key); err != nil {
			t.Fatal(err)
		}
		for i := range 2 {
			time.Sleep(time.Second)
			current, err := webhook.GetCertificate(nil)
			if err != nil || current != old {
				t.Fatal("failed reload lost last good certificate")
			}
			check(t, reads, 4+i, 1+i)
		}
		other := &certificateReads{}
		if _, err := s.tlsConfig(other); err == nil {
			t.Fatal("startup accepted missing key")
		}
		check(t, other, 1, 1)
		check(t, reads, 5, 2)
		issue("rotated")
		time.Sleep(time.Second)
		current, err := webhook.GetCertificate(nil)
		if err != nil || current == old {
			t.Fatal("rotation did not recover")
		}
		check(t, reads, 6, 2)
	})
}
