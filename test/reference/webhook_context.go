package main

import (
	"context"
	"net/http"
	"slices"
)

// WebhookRequest is local to one request. Method, host, path, raw query
// and selected headers describe the transport, not an authenticated user.
// Use AdmissionRequest.UserInfo for the identity asserted by Kubernetes.
type WebhookRequest struct {
	Method, Host, Path, RawQuery string
	// Route is set only by matching an explicitly configured method and path.
	Route, Pattern string
	headers        http.Header
	admissions     *admissionLogger
	response       *WebhookResponse
}

// Header returns the first value of an available HTTP header.
func (r WebhookRequest) Header(name string) string { return r.headers.Get(name) }

// HeaderValues preserves the order of repeated request headers.
func (r WebhookRequest) HeaderValues(name string) []string {
	return slices.Clone(r.headers.Values(name))
}

// Use an allowlist to keep credentials, cookies and application-specific
// secrets outside the handler's HTTP metadata.
func webhookRequest(req *http.Request, path string) WebhookRequest {
	h := make(http.Header)
	for _, key := range []string{"Accept", "Audit-ID", "Content-Type", "User-Agent", "Traceparent", "X-Request-ID", "X-Correlation-ID"} {
		for _, value := range req.Header.Values(key) {
			h.Add(key, value)
		}
	}
	return WebhookRequest{Method: req.Method, Host: req.Host, Path: path, RawQuery: req.URL.RawQuery, headers: h}
}

type WebhookHTTPHandler func(context.Context, WebhookRequest, []byte) (int, []byte)

func legacyWebhook(handler WebhookHandler) WebhookHTTPHandler {
	if handler == nil {
		return nil
	}
	return func(_ context.Context, req WebhookRequest, body []byte) (int, []byte) { return handler(req.Path, body) }
}
