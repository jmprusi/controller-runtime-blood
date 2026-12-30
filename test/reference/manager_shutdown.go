package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"
)

const maxManagerGrace = 5 * time.Minute

var errGracefulShutdownTimeout = errors.New("graceful shutdown timeout")

func (m *Manager) gracefulShutdownFlag(value string) error {
	ms, err := strconv.ParseUint(value, 10, 32)
	if err != nil || ms == 0 || ms > uint64(maxManagerGrace/time.Millisecond) || m.GracefulShutdownTimeout != 0 {
		return fmt.Errorf("expected a single --graceful-shutdown-timeout-ms between 1 and 300000")
	}
	m.GracefulShutdownTimeout = time.Duration(ms) * time.Millisecond
	return nil
}

func (m Manager) validateGracefulShutdown() error {
	for _, task := range m.runnables {
		if task.shutdown && m.GracefulShutdownTimeout == 0 {
			return fmt.Errorf("shutdown hooks require --graceful-shutdown-timeout-ms")
		}
	}
	if m.GracefulShutdownTimeout < 0 || m.GracefulShutdownTimeout > maxManagerGrace {
		return fmt.Errorf("invalid graceful shutdown timeout")
	}
	if m.GracefulShutdownTimeout > 0 && !m.Options.Watch {
		return fmt.Errorf("--graceful-shutdown-timeout-ms requires --watch")
	}
	return nil
}

// While the ordered groups join, an acquired Lease and admitted HTTPS requests use
// this separate lifetime. Only the manager can authorize a post-join release.
type managerShutdown struct {
	active  context.Context
	abort   context.CancelCauseFunc
	done    chan struct{}
	renewal sync.WaitGroup
}

func (m Manager) shutdownBudget(parent context.Context, local time.Duration, ended <-chan struct{}) (*managerShutdown, *webhookDrain) {
	timeout := m.GracefulShutdownTimeout
	if timeout == 0 {
		return nil, nil
	}
	active, abort := context.WithCancelCause(context.WithoutCancel(parent))
	s := &managerShutdown{active: active, abort: abort, done: make(chan struct{})}
	var drain *webhookDrain
	if ended != nil {
		httpCtx, force := context.WithCancelCause(active)
		drain = &webhookDrain{active: httpCtx, force: force, joined: ended}
	}
	go func() {
		defer close(s.done)
		select {
		case <-active.Done():
			return
		case <-parent.Done():
		}
		if cause := context.Cause(parent); !errors.Is(cause, context.Canceled) {
			abort(cause)
			return
		}
		// Both timers start at stop. A shorter local deadline closes only
		// admitted connections. An equal deadline belongs to the manager.
		global := time.NewTimer(timeout)
		defer global.Stop()
		if drain != nil && local > 0 && local < timeout {
			cutoff := time.NewTimer(local)
			defer cutoff.Stop()
			select {
			case <-active.Done():
				return
			case <-cutoff.C:
				drain.force(nil)
			}
		}
		select {
		case <-active.Done():
		case <-global.C:
			abort(errGracefulShutdownTimeout)
		}
	}()
	return s, drain
}

// finish runs after all managed work and any webhook peers join. A failure
// during shutdown must survive the already-cancelled run context.
func (s *managerShutdown) finish(result error) error {
	if s == nil {
		return result
	}
	s.abort(nil)
	<-s.done
	s.renewal.Wait()
	if cause := context.Cause(s.active); cause != context.Canceled && (result == nil || errors.Is(result, context.Canceled)) {
		return cause
	}
	return result
}
