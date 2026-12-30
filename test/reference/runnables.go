package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

// Runnable runs once per manager lifetime, independently of reconciliation.
// Returning nil finishes only this task. Honor ctx cancellation on every
// blocking operation: the manager waits for all tasks before returning.
type Runnable func(context.Context, *OperatorClient) error

type runnable struct {
	name        string
	needsLeader bool
	run         Runnable
	shutdown    bool
}

// AddRunnable schedules a watch-mode task after controller discovery. With
// election enabled, a leader-only task waits for successful acquisition.
func (m *Manager) AddRunnable(name string, needsLeader bool, run Runnable) error {
	if run == nil || len(validation.IsDNS1123Label(name)) != 0 {
		return fmt.Errorf("expected a runnable callback and DNS label name")
	}
	if len(m.runnables) >= 32 {
		return fmt.Errorf("manager supports at most 32 runnables")
	}
	for _, existing := range m.runnables {
		if existing.name == name {
			return fmt.Errorf("duplicate runnable %q", name)
		}
	}
	m.runnables = append(m.runnables, runnable{name: name, needsLeader: needsLeader, run: run})
	return nil
}

func (m Manager) startRunnables(ctx context.Context, base *apiClient, leader bool, group *sync.WaitGroup, cancel context.CancelCauseFunc) {
	for _, task := range m.runnables {
		if task.shutdown || task.needsLeader != leader {
			continue
		}
		launchRunnable(ctx, base, task, nil, group, cancel)
	}
}

func runnableClient(base *apiClient) *OperatorClient {
	// Share the authenticated transport. A task's discovery cache,
	// including explicit invalidations, belongs only to that task.
	api := *base
	api.discovered = &discoveryCache{}
	return &OperatorClient{api: &api}
}

func launchRunnable(ctx context.Context, base *apiClient, task runnable, gate <-chan struct{}, group *sync.WaitGroup, cancel context.CancelCauseFunc) {
	group.Go(func() {
		if gate != nil {
			select {
			case <-ctx.Done():
				return
			case <-gate:
			}
		}
		if ctx.Err() != nil {
			return
		}
		order := orderFor(ctx)
		if order != nil {
			runCtx, done := order.begin(ctx, task.needsLeader)
			if done == nil {
				return
			}
			defer done()
			ctx = runCtx
		}
		if err := task.run(ctx, runnableClient(base)); err != nil {
			order.report(ctx, cancel, fmt.Errorf("runnable %s: %w", task.name, err))
		}
	})
}

type monitorSpec struct {
	parent, name, mode string
	target             Resource
	key                string
	interval           time.Duration
	shutdown           bool
}

func parseMonitor(arg string) (monitorSpec, error) {
	var spec monitorSpec
	var raw string
	if stop, ok := strings.CutPrefix(arg, "--monitor-on-stop="); ok {
		raw, spec.shutdown = stop+",0", true
	} else if after, ok := strings.CutPrefix(arg, "--monitor-after="); ok {
		spec.parent, raw, ok = strings.Cut(after, ",")
		if !ok || spec.parent == "" {
			return spec, fmt.Errorf("expected a parent monitor")
		}
	} else {
		raw = strings.TrimPrefix(arg, "--monitor-object=")
	}
	fields := strings.Split(raw, ",")
	if spec.shutdown && (len(fields) != 7 || fields[1] != "all" && fields[1] != "leader") {
		return spec, fmt.Errorf("expected --monitor-on-stop=NAME,all|leader,API_VERSION,KIND,NAMESPACE,OBJECT")
	}
	if len(fields) != 7 || (fields[1] != "all" && fields[1] != "leader" && fields[1] != "elected") || fields[4] == "" {
		return spec, fmt.Errorf("expected monitor NAME,all|leader|elected,API_VERSION,KIND,NAMESPACE,OBJECT,INTERVAL_MS")
	}
	spec.name, spec.mode, spec.key = fields[0], fields[1], fields[5]
	spec.target = Resource{Version: fields[2], Kind: fields[3], Namespace: fields[4]}
	if spec.target.Namespace == "-" {
		spec.target.Namespace = ""
	}
	ms, err := strconv.ParseUint(fields[6], 10, 32)
	if len(validation.IsDNS1123Label(spec.name)) != 0 || spec.target.validate() != nil || !validObjectName(spec.key) || err != nil || ms > 86400000 {
		return spec, fmt.Errorf("invalid monitor name, target or interval")
	}
	spec.interval = time.Duration(ms) * time.Millisecond
	return spec, nil
}

func (m *Manager) addMonitors(items []monitorSpec) error {
	if len(items) > 32 {
		return fmt.Errorf("manager supports at most 32 runnables")
	}
	byName := make(map[string]monitorSpec)
	children := make(map[string][]monitorSpec)
	needsHandle := false
	for _, item := range items {
		if _, found := byName[item.name]; found {
			return fmt.Errorf("duplicate runnable %q", item.name)
		}
		byName[item.name] = item
		children[item.parent] = append(children[item.parent], item)
		needsHandle = needsHandle || item.parent != "" || item.mode == "elected"
	}
	for _, item := range items {
		for depth := 0; item.parent != ""; depth++ {
			if depth >= len(items) {
				return fmt.Errorf("monitor dependency cycle")
			}
			parent, found := byName[item.parent]
			if !found || parent.shutdown {
				return fmt.Errorf("unknown monitor parent %q", item.parent)
			}
			item = parent
		}
	}
	if needsHandle {
		var err error
		m.Handle, err = NewManagerHandle(len(items) - len(children[""]))
		if err != nil {
			return err
		}
	}
	for _, item := range children[""] {
		add := m.AddRunnable
		if item.shutdown {
			add = m.AddShutdownHook
		}
		if err := add(item.name, item.mode == "leader", item.callback(m.Handle, children)); err != nil {
			return err
		}
	}
	return nil
}

// Add children only after a successful read. Do not retain response bodies
// or propagate untrusted error messages into manager diagnostics.
func (m monitorSpec) callback(h *ManagerHandle, children map[string][]monitorSpec) Runnable {
	return func(ctx context.Context, api *OperatorClient) error {
		if m.mode == "elected" {
			select {
			case <-ctx.Done():
				return nil
			case <-h.Elected():
			}
		}
		next := children[m.name]
		for ctx.Err() == nil {
			obj, err := api.Get(ctx, m.target, m.key)
			if err != nil {
				var status *APIError
				if errors.As(metadataError(err), &status) {
					return &APIError{Code: status.Code, Reason: status.Reason, Message: "monitor request failed"}
				}
				return fmt.Errorf("monitor request failed")
			}
			if obj == nil {
				return &APIError{Code: 404, Reason: "NotFound", Message: "required object missing"}
			}
			for _, child := range next {
				if err := h.AddRunnable(child.name, child.mode == "leader", child.callback(h, children)); err != nil {
					return err
				}
			}
			next = nil
			if m.interval == 0 {
				return nil
			}
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(m.interval):
			}
		}
		return nil
	}
}
