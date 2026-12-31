package main

import (
	"context"
	"errors"
	"time"
)

// Keep cancellation and internal values from the actual run context. The
// configured base supplies defaults without masking a caller's overrides.
type managerContext struct {
	context.Context
	base context.Context
}

func (c managerContext) Value(key any) any {
	if v := c.Context.Value(key); v != nil {
		return v
	}
	return c.base.Value(key)
}

func (c managerContext) Deadline() (time.Time, bool) {
	run, hasRun := c.Context.Deadline()
	if base, ok := c.base.Deadline(); ok && (!hasRun || base.Before(run)) {
		return base, true
	}
	return run, hasRun
}

func (m Manager) withBaseContext(parent context.Context, start func(context.Context) error) error {
	// Claim the process before either manager entry point can open a listener.
	if m.priorityQueueMetrics {
		if err := m.claimPriorityMetrics(&priorityProcessUsed); err != nil {
			return err
		}
	}
	if m.BaseContext == nil {
		return m.Handle.run(parent, start)
	}
	return m.Handle.run(parent, func(parent context.Context) error {
		base := m.BaseContext()
		if base == nil {
			return errors.New("manager base context returned nil")
		}
		run, cancel := context.WithCancelCause(parent)
		defer cancel(nil)
		stop := context.AfterFunc(base, func() { cancel(context.Cause(base)) })
		defer stop()
		// AfterFunc is asynchronous even if base was cancelled at entry.
		if err := context.Cause(base); err != nil {
			cancel(err)
		}
		if err := context.Cause(run); err != nil {
			return err
		}
		return start(managerContext{Context: run, base: base})
	})
}
