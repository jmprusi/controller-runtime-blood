package main

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"unicode/utf8"
)

// MetricsRequest is the complete, sanitized view visible to application code.
// Only the presence of a literal verbose parameter survives query parsing.
type MetricsRequest struct {
	Method, Path string
	Verbose      bool
	Status       ProbeStatus
}

// MetricsResponse supports 200, 400, 404, 500 or 503 and up to 64 KiB of
// public UTF-8 text or a JSON object. The server owns all response headers.
type MetricsResponse struct {
	Code int
	Body string
	JSON bool
}

// MetricsHandler should be quick, local and safe to invoke concurrently.
type MetricsHandler func(MetricsRequest) MetricsResponse

func overlapEndpoint(a, b string) bool { return belowProbe(a, b) || belowProbe(b, a) }

// AddMetricsHandler registers an exact GET target before Run. The same TLS
// and per-path authorization settings apply to every metrics target.
func (m *Manager) AddMetricsHandler(path string, handler MetricsHandler) error {
	if handler == nil || len(path) > 255 || !validLiteralPath(path) || len(m.metricsHandlers) >= 32 {
		return fmt.Errorf("expected a handler and at most 32 literal metrics paths")
	}
	if err := m.checkMetricsPath(path); err != nil {
		return err
	}
	for other := range m.metricsHandlers {
		if overlapEndpoint(path, other) {
			return fmt.Errorf("overlapping metrics paths")
		}
	}
	if m.metricsHandlers == nil {
		m.metricsHandlers = make(map[string]MetricsHandler)
	}
	m.metricsHandlers[path] = handler
	return nil
}

func (m *Manager) checkMetricsPath(path string) error {
	for _, root := range []string{"/metrics", "/healthz", "/readyz", m.LivenessEndpointName, m.ReadinessEndpointName} {
		if root != "" && overlapEndpoint(path, root) {
			return fmt.Errorf("reserved metrics path")
		}
	}
	return nil
}

func (m *Manager) validateMetricsHandlers() error {
	if len(m.metricsHandlers) != 0 && (m.MetricsBindAddress == "" || m.MetricsBindAddress == "0") {
		return fmt.Errorf("metrics handlers require an active metrics listener")
	}
	// Probe names can be supplied after routes (including on the CLI).
	for path := range m.metricsHandlers {
		if err := m.checkMetricsPath(path); err != nil {
			return err
		}
	}
	return nil
}

func metricsVerbose(query string) bool {
	for part := range strings.SplitSeq(query, "&") {
		if part == "verbose" || strings.HasPrefix(part, "verbose=") {
			return true
		}
	}
	return false
}

func appMetricsResponse(handler MetricsHandler, request MetricsRequest) (out MetricsResponse) {
	// Never log or reflect a panic, malformed JSON or a private error message.
	defer func() {
		if recover() != nil {
			out = MetricsResponse{}
		}
	}()
	response := handler(request)
	switch response.Code {
	case 200, 400, 404, 500, 503:
	default:
		return MetricsResponse{}
	}
	if len(response.Body) > 64<<10 || !utf8.ValidString(response.Body) {
		return MetricsResponse{}
	}
	if response.JSON {
		if _, err := childJSON([]byte(response.Body)); err != nil {
			return MetricsResponse{}
		}
	}
	return response
}

func serveMetricsHandler(w http.ResponseWriter, handler MetricsHandler, req MetricsRequest) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	response := appMetricsResponse(handler, req)
	if response.Code == 0 {
		http.Error(w, "Internal Server Error", 500)
		return
	}
	media := "text/plain; charset=utf-8"
	if response.JSON {
		media = "application/json"
	}
	w.Header().Set("Content-Type", media)
	w.WriteHeader(response.Code)
	_, _ = io.WriteString(w, response.Body)
}

func metricsInfo(MetricsRequest) MetricsResponse {
	return MetricsResponse{Code: 200, JSON: true, Body: `{"runtime":"controller","status":"ok"}`}
}
