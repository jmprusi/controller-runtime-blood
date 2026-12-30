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

// Register binds a method or an empty-method fallback. POST, PUT and PATCH
// carry JSON, all other permitted methods are bodyless. GET includes HEAD.
// A terminal {path...} captures zero or more segments following its slash.
func (m *WebhookMux) Register(method, path, name string) error {
	if method != "" && !safeWebhookMethod(method) {
		return fmt.Errorf("invalid webhook method")
	}
	if !validWebhookPattern(path) || len(validation.IsDNS1123Label(name)) != 0 {
		return fmt.Errorf("invalid webhook pattern or route name")
	}
	if len(m.routes) >= 32 {
		return fmt.Errorf("at most 32 webhook routes are supported")
	}
	for _, r := range m.routes {
		if conflictingWebhookRoutes(r, method, path) {
			return fmt.Errorf("duplicate or ambiguous webhook route")
		}
	}
	m.routes = append(m.routes, webhookRoute{method, path, name})
	return nil
}

func safeWebhookMethod(method string) bool {
	if method == "" || len(method) > 32 || method == "TRACE" || method == "CONNECT" {
		return false
	}
	for i, ch := range method {
		if !(ch >= 'A' && ch <= 'Z' || i > 0 && (ch >= '0' && ch <= '9' || ch == '-')) {
			return false
		}
	}
	return true
}

func validWebhookPattern(path string) bool {
	if len(path) > 256 || path == "/healthz" || !strings.HasPrefix(path, "/") {
		return false
	}
	parts := strings.Split(path[1:], "/")
	var params []string
	for i, part := range parts {
		if !strings.HasPrefix(part, "{") {
			if !validLiteralSegment(part) {
				return false
			}
			continue
		}
		// An unprefixed wildcard would include the reserved /healthz.
		if len(parts) == 1 || !strings.HasSuffix(part, "}") || len(params) >= webhookParameterLimit {
			return false
		}
		name, multi := strings.CutSuffix(part[1:len(part)-1], "...")
		if multi && i != len(parts)-1 || name == "" || slices.Contains(params, name) {
			return false
		}
		for j, r := range name {
			if !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || j > 0 && r >= '0' && r <= '9') {
				return false
			}
		}
		params = append(params, name)
	}
	return true
}

// Like ServeMux, compare the complete sets of requests selected by each
// registration. Narrowing a method while broadening a path is a conflict.
func conflictingWebhookRoutes(r webhookRoute, method, path string) bool {
	var more, less bool
	if r.method != method {
		more = method == "" || r.method == "HEAD" && method == "GET"
		less = r.method == "" || method == "HEAD" && r.method == "GET"
		if !more && !less {
			return false
		}
	}
	a, b := strings.Split(r.path, "/"), strings.Split(path, "/")
	for i := 0; i < min(len(a), len(b)); i++ {
		x, y := webhookSegment(a[i]), webhookSegment(b[i])
		more = more || x > y
		less = less || x < y
		if x == 0 || y == 0 {
			return more == less
		}
		if x == 2 && y == 2 && a[i] != b[i] {
			return false
		}
	}
	return len(a) == len(b) && more == less
}

// A literal outranks a single capture, which outranks a terminal tail.
func webhookSegment(part string) int {
	if strings.HasSuffix(part, "...}") {
		return 0
	}
	if strings.HasPrefix(part, "{") {
		return 1
	}
	return 2
}

func webhookPathMatch(pattern, path []string) bool {
	for i, part := range pattern {
		if i >= len(path) {
			return false
		}
		switch webhookSegment(part) {
		case 0:
			return true
		case 1:
			if path[i] == "" {
				return false
			}
		default:
			if path[i] != part {
				return false
			}
		}
	}
	return len(pattern) == len(path)
}

func preferWebhookPath(a, b []string) bool {
	for i := 0; i < min(len(a), len(b)); i++ {
		x, y := webhookSegment(a[i]), webhookSegment(b[i])
		if x != y {
			return x > y
		}
	}
	return false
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
	// A tail can match an empty remainder or preserve a final slash. The
	// matcher still requires the preceding slash. Never redirect or clean.
	if len(path) > 256 || !validLiteralPath(strings.TrimSuffix(path, "/")) {
		return best
	}
	parts := strings.Split(path, "/")
	allowed := safeWebhookMethod(method)
	score := -1
	var selected []string
	for _, r := range m.routes {
		rank := 0
		if allowed {
			switch {
			case r.method == method:
				rank = 3
			case method == "HEAD" && r.method == "GET":
				rank = 2
			case r.method == "":
				rank = 1
			}
		}
		if rank < score {
			continue
		}
		pattern := strings.Split(r.path, "/")
		if !webhookPathMatch(pattern, parts) || rank == score && !preferWebhookPath(pattern, selected) {
			continue
		}
		score, selected = rank, pattern
		if rank == 0 {
			best = webhookMatch{pattern: r.path, status: http.StatusMethodNotAllowed}
		} else {
			best = webhookMatch{name: r.name, pattern: r.path}
		}
	}
	return best
}

// PathValue returns a raw segment or the entire raw suffix for a terminal
// wildcard. An absent name and an empty captured suffix both yield "".
func (r WebhookRequest) PathValue(name string) string {
	// The ellipsis belongs to the pattern, never to the capture name.
	if strings.Contains(name, ".") {
		return ""
	}
	path := strings.Split(r.Path, "/")
	for i, part := range strings.Split(r.Pattern, "/") {
		if i >= len(path) {
			break
		}
		if part == "{"+name+"}" {
			return path[i]
		}
		if part == "{"+name+"...}" {
			return strings.Join(path[i:], "/")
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
