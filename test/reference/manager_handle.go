package main

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"k8s.io/apimachinery/pkg/util/validation"
)

// ManagerHandle is a one-run registration and notification endpoint. Attach
// it before Run. Wait on Started or Done before submitting tasks from an
// external goroutine. A manager callback can add a task directly.
type ManagerHandle struct {
	mu                               sync.Mutex
	claimed                          bool
	names                            map[string]bool
	started, elected, stopping, done chan struct{}
	cancel                           context.CancelCauseFunc
	ctx                              context.Context
	arrivals                         chan runnable
	remaining                        int
}

// NewManagerHandle reserves up to limit additional tasks for one manager.
// Zero opts in only to lifecycle notifications. There are 32 slots in total.
func NewManagerHandle(limit int) (*ManagerHandle, error) {
	if limit < 0 || limit > 32 {
		return nil, fmt.Errorf("manager supports at most 32 runnables")
	}
	return &ManagerHandle{started: make(chan struct{}), elected: make(chan struct{}), stopping: make(chan struct{}), done: make(chan struct{}),
		arrivals: make(chan runnable, limit), remaining: limit, names: make(map[string]bool)}, nil
}

// Started closes after discovery and before the first task starts.
func (h *ManagerHandle) Started() <-chan struct{} { return h.started }

// Elected closes once leadership is acquired, or at startup without election.
// The event stays observed after leadership is lost. Also select on Done.
func (h *ManagerHandle) Elected() <-chan struct{} { return h.elected }

// Stopping closes on an application stop request, cancellation or run completion.
// Select on it alongside Started or Elected if either milestone may be missed.
func (h *ManagerHandle) Stopping() <-chan struct{} { return h.stopping }

// Done closes after the manager, its registered tasks and optional post-join
// Lease release have finished. Do not wait on Done inside a managed callback.
func (h *ManagerHandle) Done() <-chan struct{} { return h.done }

var errManagerStopped = fmt.Errorf("application stopped manager: %w", context.Canceled)

// Stop requests shutdown without waiting for the caller's own task. It
// returns true only for the first request. A request before Run is latched
// and consumes the single-use handle when Run is called, without starting IO.
func (h *ManagerHandle) Stop() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopping == nil || h.isStopping() || (h.ctx != nil && h.ctx.Err() != nil) {
		return false
	}
	close(h.stopping)
	if h.cancel != nil {
		h.cancel(errManagerStopped)
	}
	return true
}

func (h *ManagerHandle) isStopping() bool {
	select {
	case <-h.stopping:
		return true
	default:
		return false
	}
}

// The handle owns the outermost run context. Its cause participates in
// the same first-error arbitration as signal shutdown. Only this cause
// is converted to success, after the caller has joined and released.
func (h *ManagerHandle) run(ctx context.Context, start func(context.Context) error) error {
	if h == nil {
		return start(ctx)
	}
	if err := h.claim(); err != nil {
		return err
	}
	defer h.finish()
	child, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	h.mu.Lock()
	if h.isStopping() {
		h.mu.Unlock()
		return nil
	}
	h.cancel = cancel
	h.mu.Unlock()
	err := start(child)
	if context.Cause(child) == errManagerStopped && errors.Is(err, errManagerStopped) {
		return nil
	}
	return err
}

// AddRunnable enqueues a named task. Success reserves a slot for the manager's
// lifetime. Normal completion does not permit duplicate registration. A task
// may be cancelled before starting if the manager is shutting down.
func (h *ManagerHandle) AddRunnable(name string, needsLeader bool, run Runnable) error {
	if run == nil || len(validation.IsDNS1123Label(name)) != 0 {
		return fmt.Errorf("expected a runnable callback and DNS label name")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.isStopping() || h.ctx == nil || h.ctx.Err() != nil {
		return fmt.Errorf("manager is not running")
	}
	if h.names[name] {
		return fmt.Errorf("duplicate runnable %q", name)
	}
	if h.remaining == 0 {
		return fmt.Errorf("manager runnable limit reached")
	}
	h.names[name] = true
	h.remaining--
	// No blocking while holding the mutex. The channel has a slot for
	// every possible addition, including concurrent or nested additions.
	h.arrivals <- runnable{name: name, needsLeader: needsLeader, run: run}
	return nil
}

func (h *ManagerHandle) claim() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.claimed || h.started == nil {
		return fmt.Errorf("manager handle must be new and unused")
	}
	h.claimed = true
	return nil
}

func (h *ManagerHandle) finish() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ctx = nil
	h.cancel = nil
	if !h.isStopping() {
		close(h.stopping)
	}
	close(h.done)
	// An external owner may retain the handle to inspect notifications.
	// Avoid retaining cancelled callbacks in the buffered channel.
	h.arrivals = nil
}

func (h *ManagerHandle) start(ctx context.Context, tasks []runnable, base *apiClient, group *sync.WaitGroup, cancel context.CancelCauseFunc, election bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.isStopping() || ctx.Err() != nil {
		return
	}
	for _, task := range tasks {
		h.names[task.name] = true
	}
	h.ctx = ctx
	// A runnable can wait on Elected or Stopping. Wake it even when a peer
	// fails before election, since finish runs only after every task joins.
	context.AfterFunc(ctx, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if !h.isStopping() {
			close(h.stopping)
		}
	})
	if !election {
		close(h.elected)
	}
	close(h.started)
	if n := h.remaining; n > 0 {
		// Only this member of group starts new goroutines. The group count
		// therefore cannot transition from zero while Wait is in progress.
		group.Go(func() {
			for range n {
				select {
				case <-ctx.Done():
					return
				case task := <-h.arrivals:
					var gate <-chan struct{}
					if task.needsLeader {
						gate = h.elected
					}
					launchRunnable(ctx, base, task, gate, group, cancel)
				}
			}
		})
	}
}

func (h *ManagerHandle) elect() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ctx != nil && !h.isStopping() && h.ctx.Err() == nil {
		close(h.elected)
	}
}
