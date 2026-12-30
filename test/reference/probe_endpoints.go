package main

import (
	"fmt"
	"io"
	"net/http"
	"strings"
)

type probeEndpoints struct{ live, ready string }

func (m *Manager) probeNames() probeEndpoints {
	return probeEndpoints{m.LivenessEndpointName, m.ReadinessEndpointName}
}

func (p probeEndpoints) defaults() probeEndpoints {
	if p.live == "" {
		p.live = "/healthz"
	}
	if p.ready == "" {
		p.ready = "/readyz"
	}
	return p
}

// Match exact segments without ServeMux path cleaning or redirects.
func belowProbe(path, root string) bool { return path == root || strings.HasPrefix(path, root+"/") }

func (p probeEndpoints) validate() error {
	p = p.defaults()
	for _, path := range []string{p.live, p.ready} {
		if len(path) > 255 || !validLiteralPath(path) || belowProbe(path, "/metrics") {
			return fmt.Errorf("invalid or reserved probe endpoint")
		}
	}
	if belowProbe(p.live, p.ready) || belowProbe(p.ready, p.live) {
		return fmt.Errorf("overlapping probe endpoints")
	}
	return nil
}

func (p probeEndpoints) lookup(path string) (ready bool, name string, found bool) {
	p = p.defaults()
	root := p.live
	if belowProbe(path, p.ready) {
		root, ready = p.ready, true
	}
	if path == root {
		return ready, "", true
	}
	if value, ok := strings.CutPrefix(path, root+"/"); ok && value != "" && !strings.Contains(value, "/") {
		return ready, value, true
	}
	return false, "", false
}

const probeBodyLimit = 64 << 10

// Like healthz.Handler, accept ordinary methods. No request headers or body
// reach the checks. Never tunnel, upgrade or buffer an unbounded upload.
func acceptProbeRequest(w http.ResponseWriter, r *http.Request) bool {
	upgrade := len(r.Header.Values("Upgrade")) != 0
	for _, h := range r.Header.Values("Connection") {
		for token := range strings.SplitSeq(h, ",") {
			if strings.EqualFold(strings.TrimSpace(token), "upgrade") {
				upgrade = true
			}
		}
	}
	if upgrade || strings.EqualFold(r.Method, http.MethodConnect) {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return false
	}
	if r.Body != nil && r.Body != http.NoBody {
		n, err := io.Copy(io.Discard, io.LimitReader(r.Body, probeBodyLimit+1))
		if n > probeBodyLimit {
			w.Header().Set("Connection", "close")
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return false
		}
		if err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return false
		}
	}
	return true
}
