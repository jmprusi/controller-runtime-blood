package main

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/util/validation"
)

type webhookRoute struct {
	method, path, name string
}

const webhookParameterLimit = 8

// WebhookMux is an explicit routing table for JSON handlers. Configure it
// before serving. Routes are matched against the exact wire path, excluding
// the query. No redirects, path cleaning, decoding or prefix matches.
type WebhookMux struct {
	routes []webhookRoute
}

// Register binds bodyless GET (also HEAD) and DELETE or JSON POST, PUT
// and PATCH. A {parameter} captures exactly one unescaped, unreserved
// segment. More specific patterns win independently for each method.
func (m *WebhookMux) Register(method, path, name string) error {
	switch method {
	case http.MethodGet, http.MethodDelete, http.MethodPost, http.MethodPut, http.MethodPatch:
	default:
		return fmt.Errorf("invalid webhook method")
	}
	if !validWebhookPattern(path) || len(validation.IsDNS1123Label(name)) != 0 {
		return fmt.Errorf("invalid webhook pattern or route name")
	}
	if len(m.routes) >= 32 {
		return fmt.Errorf("at most 32 webhook routes are supported")
	}
	for _, r := range m.routes {
		if r.method == method && ambiguousWebhookPatterns(r.path, path) {
			return fmt.Errorf("duplicate or ambiguous webhook route")
		}
	}
	m.routes = append(m.routes, webhookRoute{method, path, name})
	return nil
}

func validWebhookPattern(path string) bool {
	if len(path) > 256 || path == "/healthz" || !strings.HasPrefix(path, "/") {
		return false
	}
	var params []string
	for part := range strings.SplitSeq(path[1:], "/") {
		if !strings.HasPrefix(part, "{") {
			if !validLiteralSegment(part) {
				return false
			}
			continue
		}
		// A top-level wildcard would include the reserved /healthz.
		if len(part) < 3 || !strings.HasSuffix(part, "}") || len(params) >= webhookParameterLimit ||
			len(path) == len(part)+1 || slices.Contains(params, part) {
			return false
		}
		for i, r := range part[1 : len(part)-1] {
			if !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || i > 0 && r >= '0' && r <= '9') {
				return false
			}
		}
		params = append(params, part)
	}
	return true
}

// Overlapping patterns for one method must be strictly ordered by inclusion.
func ambiguousWebhookPatterns(left, right string) bool {
	a, b := strings.Split(left, "/"), strings.Split(right, "/")
	if len(a) != len(b) {
		return false
	}
	var more, less bool
	for i, segment := range a {
		x, y := strings.HasPrefix(segment, "{"), strings.HasPrefix(b[i], "{")
		switch {
		case x && !y:
			less = true
		case !x && y:
			more = true
		case !x && !y && segment != b[i]:
			return false
		}
	}
	return more == less
}

type webhookMatch struct {
	name, pattern string
	status        int
}

func (m WebhookMux) match(method, path string) webhookMatch {
	if len(m.routes) == 0 {
		return webhookMatch{}
	}
	best := webhookMatch{status: http.StatusNotFound}
	if len(path) > 256 || !validLiteralPath(path) {
		return best
	}
	if method == http.MethodHead {
		method = http.MethodGet
	}
	parts := strings.Split(path, "/")
	// Registration rejects intersecting, incomparable patterns. Of those
	// matching the method, the fewest captures gives the most specific.
	limit := webhookParameterLimit + 1
routes:
	for _, r := range m.routes {
		sameMethod := r.method == method
		if !sameMethod && best.status == 0 {
			continue
		}
		pattern := strings.Split(r.path, "/")
		if len(parts) != len(pattern) {
			continue
		}
		captures := 0
		for i, s := range pattern {
			if strings.HasPrefix(s, "{") {
				captures++
			} else if parts[i] != s {
				continue routes
			}
		}
		if captures >= limit && (!sameMethod || best.status == 0) {
			continue
		}
		limit = captures
		if sameMethod {
			best = webhookMatch{name: r.name, pattern: r.path}
		} else {
			best = webhookMatch{status: http.StatusMethodNotAllowed, pattern: r.path}
		}
	}
	return best
}

// PathValue returns the segment captured by name, or "" if absent.
func (r WebhookRequest) PathValue(name string) string {
	path := strings.Split(r.Path, "/")
	for i, part := range strings.Split(r.Pattern, "/") {
		if i < len(path) && part == "{"+name+"}" {
			return path[i]
		}
	}
	return ""
}

// Paths returns distinct registered paths in order for webhook metrics.
func (m WebhookMux) Paths() []string {
	var paths []string
	for _, r := range m.routes {
		if !slices.Contains(paths, r.path) {
			paths = append(paths, r.path)
		}
	}
	return paths
}

// WebhookStarted is a per-listener lifecycle check. It requires successful
// TLS configuration and a bound listener, without an extra TLS connection.
// Use one instance per server. It returns to false when serving stops.
type WebhookStarted struct {
	running atomic.Bool
}

func (s *WebhookStarted) IsStarted() bool { return s != nil && s.running.Load() }

func (s *WebhookStarted) StartedChecker() error {
	if !s.IsStarted() {
		return fmt.Errorf("webhook server is not running")
	}
	return nil
}
