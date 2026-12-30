package main

import (
	"errors"
	"net/http"
	"net/http/httptrace"
	"strings"
	"testing"
)

func TestRESTDNSObservations(t *testing.T) {
	m := &restClientMetrics{}
	req, err := http.NewRequest("GET", "https://api.private:6443/prefix", nil)
	if err != nil {
		t.Fatal(err)
	}
	if m.traceDNS(req) != req {
		t.Fatal("disabled trace changed request")
	}
	if err = m.options.parse("duration,dns"); err != nil {
		t.Fatal(err)
	}
	trace := httptrace.ContextClientTrace(m.traceDNS(req).Context())
	if trace == nil || httptrace.ContextClientTrace(req.Context()) != nil {
		t.Fatal("trace must be scoped to a single attempt")
	}
	done := httptrace.DNSDoneInfo{Err: errors.New("private resolver failure")}
	trace.DNSDone(done)
	for _, host := range []string{"127.0.0.1", "::1", "localhost:8080", "user@proxy", "private/path", "bad\nname", ""} {
		trace.DNSStart(httptrace.DNSStartInfo{Host: host})
		trace.DNSDone(done)
	}
	if text := restScrape(m); strings.Contains(text, "rest_client_dns_") {
		t.Fatalf("invalid DNS series %s", text)
	}
	trace.DNSStart(httptrace.DNSStartInfo{Host: "proxy.local"})
	trace.DNSDone(done)
	trace.DNSDone(done)
	text := restScrape(m)
	if !strings.Contains(text, `rest_client_dns_resolution_duration_seconds_count{host="proxy.local"} 1`) || strings.Contains(text, "private") || strings.Contains(text, "verb=") {
		t.Errorf("unexpected DNS samples %s", text)
	}
}
