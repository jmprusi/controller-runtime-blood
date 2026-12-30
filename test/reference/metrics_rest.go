package main

import (
	"fmt"
	"io"
	"maps"
	"net/http"
	"strconv"
	"sync"
)

// Only manager-owned transports report here. Their authorities come from
// registration or election configuration, never a response or redirect.
type restClientMetrics struct {
	mu         sync.Mutex
	counts     map[restSeries]uint64
	retries    map[restSeries]uint64
	options    RESTMetricOptions
	histograms [len(restFamilies)]map[restVerb]restHistogram
}

type restSeries struct {
	host, method string
	code         int
}

// Mirror client-go's withRetry.After boundary. A streaming watch counts
// immediately at its HTTP headers. Later body failures and Status envelopes
// never change that observation or count as an extra request.
func (m *restClientMetrics) observe(req *http.Request, resp *http.Response) {
	m.observeHeaders(req, resp, -1)
}

func validRESTLabels(req *http.Request) bool {
	switch req.Method {
	case http.MethodGet, http.MethodPost, http.MethodPatch, http.MethodPut, http.MethodDelete:
	default:
		return false
	}
	host := req.URL.Host
	if len(host) == 0 || len(host) > 260 {
		return false
	}
	for _, ch := range host {
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' ||
			ch == '.' || ch == '-' || ch == '_' || ch == ':' || ch == '[' || ch == ']') {
			return false
		}
	}
	return true
}

func (m *restClientMetrics) observeHeaders(req *http.Request, resp *http.Response, size int) {
	m.observeAttempt(req, resp, size, false)
}

func (m *restClientMetrics) observeAttempt(req *http.Request, resp *http.Response, size int, retry bool) {
	if m == nil || !validRESTLabels(req) {
		return
	}
	key := restSeries{host: req.URL.Host, method: req.Method}
	if resp != nil && resp.StatusCode >= 100 && resp.StatusCode <= 999 {
		key.code = resp.StatusCode
	}
	m.mu.Lock()
	if m.counts == nil {
		m.counts = make(map[restSeries]uint64)
	}
	m.counts[key]++
	if retry && m.options.Retries {
		if m.retries == nil {
			m.retries = make(map[restSeries]uint64)
		}
		m.retries[key]++
	}
	if size >= 0 && m.options.RequestSize {
		m.record(requestBytes, restVerb{key.host, key.method}, uint64(size))
	}
	m.mu.Unlock()
}

func (m *restClientMetrics) write(w io.Writer, family func(string, string, string)) {
	if m == nil {
		return
	}
	m.mu.Lock()
	rows := maps.Clone(m.counts)
	retries := maps.Clone(m.retries)
	var histograms [len(restFamilies)]map[restVerb]restHistogram
	for i, series := range m.histograms {
		histograms[i] = maps.Clone(series)
	}
	m.mu.Unlock()
	if len(rows) != 0 {
		const name = "rest_client_requests_total"
		family(name, "counter", "Number of HTTP requests, partitioned by status code, method, and host.")
		for k, n := range rows {
			code := "<error>"
			if k.code != 0 {
				code = strconv.Itoa(k.code)
			}
			fmt.Fprintf(w, "%s{code=%q,host=%q,method=%q} %d\n", name, code, k.host, k.method, n)
		}
	}
	if len(retries) != 0 {
		const name = "rest_client_request_retries_total"
		family(name, "counter", "Number of request retries, partitioned by status code, verb, and host.")
		for k, n := range retries {
			code := "<error>"
			if k.code != 0 {
				code = strconv.Itoa(k.code)
			}
			fmt.Fprintf(w, "%s{code=%q,host=%q,verb=%q} %d\n", name, code, k.host, k.method, n)
		}
	}
	for metric, series := range histograms {
		if len(series) > 0 {
			writeRESTHistogram(w, family, metric, series)
		}
	}
}
