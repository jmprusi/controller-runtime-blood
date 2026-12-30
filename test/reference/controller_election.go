package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
)

// ControllerElection specifies when a registration starts sources and work.
// The zero value inherits the manager's election and warmup settings.
type ControllerElection string

const (
	ControllerAll    ControllerElection = "all"
	ControllerLeader ControllerElection = "leader"
	ControllerWarm   ControllerElection = "warm"
)

// SetControllerElection applies to the controller and, for a typed
// registration, its target worker pool. All other tasks retain their own
// election policy. Call after registering the controller and before Run.
func (m *Manager) SetControllerElection(name string, mode ControllerElection) error {
	if mode != ControllerAll && mode != ControllerLeader && mode != ControllerWarm {
		return fmt.Errorf("expected controller election mode all, leader or warm")
	}
	for i := range m.controllers {
		entry := &m.controllers[i]
		if entry.name != name {
			continue
		}
		if entry.election != "" {
			return fmt.Errorf("duplicate controller election policy for %s", name)
		}
		entry.election = mode
		if entry.typedWorkers > 0 {
			for j := range m.runnables {
				if m.runnables[j].name == name {
					m.runnables[j].needsLeader = mode != ControllerAll
				}
			}
		}
		return nil
	}
	return fmt.Errorf("unknown controller %q for election policy", name)
}

func (m *Manager) configureControllerElection(specs []string) error {
	for _, spec := range specs {
		name, value, ok := strings.Cut(spec, ",")
		if !ok {
			return fmt.Errorf("expected --controller-election=NAME,all|leader|warm")
		}
		if err := m.SetControllerElection(name, ControllerElection(value)); err != nil {
			return err
		}
	}
	return nil
}

// Start all-replica and warming sources together. A cold controller has no
// startup deadline, tasks or sources until the Lease is actually acquired.
func (m Manager) electionGroups() (early, late, warming uint64) {
	for i, entry := range m.controllers {
		bit := uint64(1) << i
		switch {
		case m.Election == nil || entry.election == ControllerAll:
			early |= bit
		case entry.election == ControllerWarm || (entry.election == "" && m.Election.Warmup):
			early |= bit
			warming |= bit
		default:
			late |= bit
		}
	}
	return
}

func (l *lifecycle) activationFor(id int) <-chan struct{} {
	if l != nil && l.warming&(uint64(1)<<id) != 0 {
		return l.activation
	}
	return nil
}

// A group owns its startup deadlines and snapshots, but uses the original
// registration IDs for cache readers, metrics, event recorders and probes.
func (m Manager) startControllers(ctx context.Context, bindings [][]*Binding, health *lifecycle, group *sync.WaitGroup, cancel context.CancelCauseFunc, opts RunOptions, members uint64) {
	if members == 0 || ctx.Err() != nil {
		return
	}
	if !m.ShareInformers && opts.Cache && opts.Watch {
		for id := range m.controllers {
			if members&(uint64(1)<<id) != 0 {
				health.initial[id] = m.startCacheSync(id, 1, cancel)
			}
		}
	}
	feeds := make([]*subscription, len(m.controllers))
	order := orderFor(ctx)
	if m.ShareInformers {
		var err error
		cacheCtx, cacheFailure := ctx, cancel
		if order != nil {
			cacheCtx = order.caches
			cacheFailure = func(err error) { order.report(cacheCtx, cancel, err) }
		}
		feeds, err = m.startFeeds(cacheCtx, bindings, health, group, cacheFailure, members)
		if err != nil {
			cacheFailure(err)
			return
		}
	}
	for i, entry := range m.controllers {
		if members&(uint64(1)<<i) == 0 {
			continue
		}
		group.Go(func() {
			ctx := ctx
			if order != nil {
				runCtx, done := order.begin(ctx, entry.election != ControllerAll)
				if done == nil {
					return
				}
				defer done()
				ctx = runCtx
			}
			defer health.controllers[i].queue.retire()
			r := Mirror{binding: bindings[i][0], controllers: []Controller{entry.policy}, health: health, id: i, metrics: &health.controllers[i], options: opts}
			r.options.retryDelay = entry.policy.RetryDelay
			r.options.rateLimiter = entry.policy.RateLimiter
			if entry.policy.Request != nil {
				r.options.requestController = entry.name
				r.options.MaxAttempts = m.Options.MaxAttempts
				r.options.IsolateErrors = true
			}
			if feeds[i] != nil {
				r.reader = feeds[i].reader
			}
			if m.RecordEvents {
				r.recorder = newRecorder(r.binding.api, r.metrics, m.Election, m.EventSeriesMS, m.EventBatchMS)
				drain := r.recorder.start(ctx)
				defer drain()
			}
			if client := r.binding.operatorClient(); client != nil {
				client.metrics, client.recorder = r.metrics, r.recorder
				if m.ReadYourWrites {
					client.writes = r.reader
				}
			}
			var err error
			if len(bindings[i]) > 1 || m.ShareInformers || health.activationFor(i) != nil {
				err = r.runInformers(ctx, bindings[i], opts.Workers, &entry, feeds[i])
			} else {
				err = r.run(ctx, entry.resource.Namespace, opts.Watch, opts.Cache, opts.Workers)
			}
			if err != nil {
				order.report(ctx, cancel, fmt.Errorf("controller %s: %w", entry.name, err))
			}
		})
	}
}
