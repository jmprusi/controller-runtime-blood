package main

import (
	"net"
	"net/http"
	"net/http/httptrace"
	"sync"
	"time"
)

// As in client-go rest.newDNSMetricsTrace, observe the resolver's actual
// host. With a tunnel the proxy is resolved locally, and the API host is not.
// Never report a lookup simply because a request was made.
func (m *restClientMetrics) traceDNS(req *http.Request) *http.Request {
	if m == nil || !m.options.DNS {
		return req
	}
	var mu sync.Mutex
	var host string
	var started time.Time
	trace := &httptrace.ClientTrace{
		DNSStart: func(info httptrace.DNSStartInfo) {
			mu.Lock()
			host, started = info.Host, time.Now()
			mu.Unlock()
		},
		DNSDone: func(_ httptrace.DNSDoneInfo) {
			mu.Lock()
			name, begin := host, started
			started = time.Time{}
			mu.Unlock()
			if begin.IsZero() || !dnsMetricHost(name) {
				return
			}
			elapsed := time.Since(begin)
			m.mu.Lock()
			m.record(dnsDuration, restVerb{host: name}, uint64(elapsed))
			m.mu.Unlock()
		},
	}
	return req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
}

func dnsMetricHost(host string) bool {
	if len(host) == 0 || len(host) > 253 || net.ParseIP(host) != nil {
		return false
	}
	for _, ch := range host {
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '.' || ch == '-' || ch == '_') {
			return false
		}
	}
	return true
}
