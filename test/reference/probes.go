package main

import (
	"fmt"
	"net/http"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
)

// ProbeStatus contains only local observations. No object data, credentials
// or API server errors are passed to checks or exposed by the listener.
type ProbeStatus struct {
	Leader, CachesSynced bool
	Pending              int64
	controllers          []ControllerStatus
}

type ControllerStatus struct {
	Name            string
	Synced          bool
	Active          int64
	Success, Errors uint64
}

func (s ProbeStatus) Controller(name string) (ControllerStatus, bool) {
	for _, c := range s.controllers {
		if c.Name == name {
			return c, true
		}
	}
	return ControllerStatus{}, false
}

// A check must return promptly and may run concurrently on multiple probes.
type ProbeCheck func(ProbeStatus) bool

type namedCheck struct {
	name       string
	controller string
	check      ProbeCheck
}

type probeChecks struct{ health, ready []namedCheck }

func (p *probeChecks) add(ready bool, check namedCheck) error {
	if check.check == nil || len(validation.IsDNS1123Label(check.name)) != 0 {
		return fmt.Errorf("invalid probe check %q", check.name)
	}
	destination := &p.health
	if ready {
		destination = &p.ready
	}
	if slices.ContainsFunc(*destination, func(c namedCheck) bool { return c.name == check.name }) {
		return fmt.Errorf("duplicate probe check %q", check.name)
	}
	*destination = append(*destination, check)
	return nil
}

// AddHealthzCheck registers a liveness condition before Manager.Run.
func (m *Manager) AddHealthzCheck(name string, check ProbeCheck) error {
	return m.checks.add(false, namedCheck{name: name, check: check})
}

// AddReadyzCheck adds a condition to the manager's cache readiness gate.
func (m *Manager) AddReadyzCheck(name string, check ProbeCheck) error {
	return m.checks.add(true, namedCheck{name: name, check: check})
}

func (m *Manager) checkFlag(ready bool, value string) error {
	parts := strings.Split(value, ",")
	c := namedCheck{name: parts[0]}
	switch len(parts) {
	case 2:
		switch parts[1] {
		case "ping":
			c.check = func(ProbeStatus) bool { return true }
		case "leader":
			c.check = func(s ProbeStatus) bool { return s.Leader }
		case "cache":
			c.check = func(s ProbeStatus) bool { return s.CachesSynced }
		}
	case 3:
		name := parts[2]
		if len(validation.IsDNS1123Label(name)) != 0 {
			return fmt.Errorf("invalid controller name in probe")
		}
		c.controller = name
		switch parts[1] {
		case "controller":
			c.check = func(s ProbeStatus) bool { x, ok := s.Controller(name); return ok && x.Synced }
		case "reconciled":
			c.check = func(s ProbeStatus) bool { x, ok := s.Controller(name); return ok && x.Success != 0 }
		}
	}
	return m.checks.add(ready, c)
}

func (m *Manager) validateChecks() error {
	if err := m.probeNames().validate(); err != nil {
		return err
	}
	for _, list := range [][]namedCheck{m.checks.health, m.checks.ready} {
		for _, c := range list {
			if c.controller != "" && !slices.ContainsFunc(m.controllers, func(r registration) bool { return r.name == c.controller }) {
				return fmt.Errorf("unknown controller %q for check %q", c.controller, c.name)
			}
		}
	}
	return nil
}

func (l *lifecycle) probeStatus(details bool) ProbeStatus {
	mask := l.readyMask()
	pending := l.pending.Load()
	s := ProbeStatus{Leader: l.leader.Load() != 0, CachesSynced: mask == l.all && pending == 0, Pending: pending}
	if details {
		s.controllers = make([]ControllerStatus, len(l.registrations()))
		for i := range l.registrations() {
			c := &l.controllers[i]
			s.controllers[i] = ControllerStatus{
				Name: c.name, Synced: mask&(1<<i) != 0, Active: c.active.Load(),
				Success: c.success.Load(), Errors: c.failures.Load(),
			}
		}
	}
	return s
}

// Evaluate the same local snapshot for all checks in an aggregate request.
// A named endpoint runs its check independently, without granting readiness.
func (l *lifecycle) probe(w http.ResponseWriter, r *http.Request) {
	target := r.URL.EscapedPath()
	if l.probeCompat {
		target = strings.TrimSuffix(target, "/")
	}
	ready, name, found := l.probes.lookup(target)
	if !found {
		http.NotFound(w, r)
		return
	}
	checks := l.checks.health
	if ready {
		checks = l.checks.ready
	}
	status := l.probeStatus(len(checks) > 0)
	if l.probeCompat {
		serveCompatProbe(w, r, checks, status, ready, name)
		return
	}
	named := name != ""
	ok := named || !ready || status.CachesSynced
	verbose := !named && slices.ContainsFunc(strings.Split(r.URL.RawQuery, "&"), func(part string) bool { k, _, _ := strings.Cut(part, "="); return k == "verbose" })
	var body strings.Builder
	found = !named
	for _, c := range checks {
		if named && name != c.name {
			continue
		}
		found = true
		pass := c.check(status)
		ok = ok && pass
		if verbose {
			if pass {
				fmt.Fprintf(&body, "[+]%s ok\n", c.name)
			} else {
				fmt.Fprintf(&body, "[-]%s failed\n", c.name)
			}
		}
	}
	if !found {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if !ok {
		w.WriteHeader(http.StatusServiceUnavailable)
		if ready {
			body.WriteString("not ready\n")
		} else {
			body.WriteString("not healthy\n")
		}
	} else {
		body.WriteString("ok\n")
	}
	fmt.Fprint(w, body.String())
}
