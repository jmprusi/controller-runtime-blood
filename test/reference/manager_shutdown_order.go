package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// AddShutdownHook registers a bounded clean-stop callback with a fresh
// manager API client. Hooks run alongside cancellation of their own group.
// A leader hook runs only if this manager acquired leadership. Respect ctx:
// the shared graceful deadline or a peer's failure cancels all remaining work.
func (m *Manager) AddShutdownHook(name string, needsLeader bool, run Runnable) error {
	if err := m.AddRunnable(name, needsLeader, run); err != nil {
		return err
	}
	m.runnables[len(m.runnables)-1].shutdown = true
	return nil
}

// One admission lock closes registration before either Wait starts. This
// includes work launched by a late ManagerHandle.AddRunnable or acquisition.
type shutdownOrder struct {
	mu                     sync.Mutex
	closed, elected        bool
	work                   [2]sync.WaitGroup
	budget                 *managerShutdown
	hooks, leader, caches  context.Context
	stopLeader, stopCaches context.CancelFunc
}

type shutdownOrderKey struct{}

func orderFor(ctx context.Context) *shutdownOrder {
	s, _ := ctx.Value(shutdownOrderKey{}).(*shutdownOrder)
	return s
}

// A retained leader or cache can fail after the parent has already stopped.
// Preserve errors from still-live phases in the separate shutdown budget.
func (s *shutdownOrder) report(phase context.Context, cancel context.CancelCauseFunc, err error) {
	live := s != nil && phase.Err() == nil
	if live && errors.Is(err, context.Canceled) {
		err = fmt.Errorf("manager task failed: %v", err)
	}
	cancel(err)
	if live {
		s.budget.abort(err)
	}
}

func (m Manager) orderedWork(ctx, parent context.Context, budget *managerShutdown, api *apiClient, tasks *sync.WaitGroup) context.Context {
	if budget == nil {
		return ctx
	}
	// Keep the worker's context values, including the typed metrics and
	// watch error sink, but honor the manager deadline during teardown.
	active := managerContext{Context: budget.active, base: context.WithoutCancel(ctx)}
	s := &shutdownOrder{budget: budget, hooks: active, elected: m.Election == nil}
	s.leader, s.stopLeader = context.WithCancel(active)
	s.caches, s.stopCaches = context.WithCancel(active)
	tasks.Go(func() {
		defer s.stopCaches()
		defer s.stopLeader()
		<-ctx.Done()
		s.mu.Lock()
		s.closed = true
		elected := s.elected
		s.mu.Unlock()
		if !errors.Is(context.Cause(parent), context.Canceled) {
			budget.abort(context.Cause(ctx))
			return
		}
		s.joinGroup(m.runnables, api, false)
		s.stopLeader()
		if elected && active.Err() == nil {
			s.joinGroup(m.runnables, api, true)
		}
	})
	return context.WithValue(ctx, shutdownOrderKey{}, s)
}

func (s *shutdownOrder) acquired(ctx context.Context) bool {
	if s == nil {
		return ctx.Err() == nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || ctx.Err() != nil {
		return false
	}
	s.elected = true
	return true
}

func (s *shutdownOrder) group(leader bool) *sync.WaitGroup {
	if leader {
		return &s.work[1]
	}
	return &s.work[0]
}

func (s *shutdownOrder) begin(ctx context.Context, leader bool) (context.Context, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || ctx.Err() != nil {
		return nil, nil
	}
	group := s.group(leader)
	group.Add(1)
	if leader {
		return s.leader, group.Done
	}
	return ctx, group.Done
}

func (s *shutdownOrder) joinGroup(tasks []runnable, base *apiClient, leader bool) {
	group := s.group(leader)
	for _, task := range tasks {
		if !task.shutdown || task.needsLeader != leader {
			continue
		}
		group.Go(func() {
			if s.hooks.Err() != nil {
				return
			}
			if err := task.run(s.hooks, runnableClient(base)); err != nil {
				// A hook returning context.Canceled on its own is still a failure.
				// Never mistake that for the parent's authorized cancellation.
				s.budget.abort(fmt.Errorf("shutdown hook %s: %v", task.name, err))
			}
		})
	}
	group.Wait()
}
