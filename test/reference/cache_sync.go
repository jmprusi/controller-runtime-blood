package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const defaultCacheSyncTimeout = 2 * time.Minute

// SetCacheSyncTimeout overrides the manager's timeout for one registration.
// The watch may be shared. Each subscriber has its own startup deadline.
func (m *Manager) SetCacheSyncTimeout(name string, limit time.Duration) error {
	if name == "" || limit < time.Millisecond || limit > 24*time.Hour {
		return fmt.Errorf("expected controller name and cache sync timeout from 1ms to 24h")
	}
	if m.syncTimeouts == nil {
		m.syncTimeouts = make(map[string]time.Duration)
	}
	if _, found := m.syncTimeouts[name]; found {
		return fmt.Errorf("duplicate cache sync timeout for controller %s", name)
	}
	m.syncTimeouts[name] = limit
	return nil
}

func (m *Manager) cacheSyncFlag(value string) error {
	name, raw, named := strings.Cut(value, ",")
	if !named {
		raw = value
	}
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || n == 0 || n > 86400000 {
		return fmt.Errorf("expected --cache-sync-timeout-ms=[NAME,]MS from 1 to 86400000")
	}
	limit := time.Duration(n) * time.Millisecond
	if named {
		return m.SetCacheSyncTimeout(name, limit)
	}
	if m.CacheSyncTimeout != 0 {
		return fmt.Errorf("duplicate default cache sync timeout")
	}
	m.CacheSyncTimeout = limit
	return nil
}

func (m Manager) validateCacheSync(opts RunOptions) error {
	if m.CacheSyncTimeout == 0 && len(m.syncTimeouts) == 0 {
		return nil
	}
	if !opts.Watch || !opts.Cache {
		return fmt.Errorf("--cache-sync-timeout-ms requires --watch and --cache")
	}
	if m.CacheSyncTimeout != 0 && (m.CacheSyncTimeout < time.Millisecond || m.CacheSyncTimeout > 24*time.Hour) {
		return fmt.Errorf("expected cache sync timeout from 1ms to 24h")
	}
	for name := range m.syncTimeouts {
		found := false
		for _, entry := range m.controllers {
			if entry.name == name {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("unknown cache sync controller %s", name)
		}
	}
	return nil
}

// Start only when sources can run. Discovery, cold election and the
// reconciliation of initial items are outside the cache-sync budget.
type cacheSyncLimit struct {
	remaining atomic.Int64
	timer     *time.Timer
}

func (m Manager) startCacheSync(id, count int, cancel context.CancelCauseFunc) *cacheSyncLimit {
	name := m.controllers[id].name
	delay := m.syncTimeouts[name]
	if delay == 0 {
		delay = m.CacheSyncTimeout
	}
	if delay == 0 {
		delay = defaultCacheSyncTimeout
	}
	limit := &cacheSyncLimit{}
	limit.remaining.Store(int64(count))
	limit.timer = time.AfterFunc(delay, func() {
		// A timer racing with the last complete snapshot cannot undo sync.
		if limit.remaining.Swap(0) > 0 {
			cancel(fmt.Errorf("controller %s: timed out waiting for cache sync", name))
		}
	})
	return limit
}

func (l *cacheSyncLimit) complete() {
	if l.remaining.Add(-1) == 0 {
		l.timer.Stop()
	}
}

func (l *cacheSyncLimit) stop() {
	l.remaining.Store(0)
	l.timer.Stop()
}

func (l *lifecycle) initialSync(id int) {
	if l != nil && id < len(l.initial) && l.initial[id].remaining.Load() > 0 {
		l.initial[id].complete()
	}
}

func (f *sharedFeed) initialSync() {
	for _, subscriber := range f.syncLimits {
		subscriber.complete()
	}
	f.syncLimits = nil
}
