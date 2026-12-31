package main

import (
	"crypto/tls"
	"fmt"
	"io"
	"sync/atomic"
)

// One pair per manager run, shared by its webhook and metrics listeners.
// Count on-demand reads of reloadable pairs including the initial load.
// Pinned credentials, cached handshakes and peer validation are unrelated.
type certificateReads struct {
	attempts atomic.Uint64
	failures atomic.Uint64
}

func (r *certificateReads) load(s WebhookServer) (*tls.Certificate, error) {
	if r == nil || s.ReloadInterval == 0 {
		return s.loadIdentity()
	}
	r.attempts.Add(1)
	pair, err := s.loadIdentity()
	if err != nil {
		r.failures.Add(1)
	}
	return pair, err
}

func (r *certificateReads) write(w io.Writer, family func(string, string, string)) {
	const total = "certwatcher_read_certificate_total"
	const failed = "certwatcher_read_certificate_errors_total"
	var attempts, failures uint64
	if r != nil {
		// Read failures first so a concurrent load cannot yield more
		// failures than attempts in a single scrape.
		failures = r.failures.Load()
		attempts = r.attempts.Load()
	}
	family(total, "counter", "Total number of certificate reads")
	fmt.Fprintln(w, total, attempts)
	family(failed, "counter", "Total number of certificate read errors")
	fmt.Fprintln(w, failed, failures)
}
