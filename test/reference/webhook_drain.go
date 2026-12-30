package main

import (
	"context"
	"errors"
	"time"
)

// The listener and incomplete headers follow the manager's cancellation.
// Admitted handlers retain its values, but share a separate cancellation
// boundary. Join wakes the timer as soon as the last peer finishes.
type webhookDrain struct {
	active context.Context
	force  context.CancelCauseFunc
	joined <-chan struct{}
}

func drainWebhookRequests(ctx context.Context, timeout time.Duration, joined <-chan struct{}) (*webhookDrain, func()) {
	active, force := context.WithCancelCause(context.WithoutCancel(ctx))
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer force(nil)
		select {
		case <-active.Done():
			return
		case <-ctx.Done():
		}
		// signal.NotifyContext and ManagerHandle.Stop both wrap Canceled.
		if errors.Is(context.Cause(ctx), context.Canceled) {
			timer := time.NewTimer(timeout)
			defer timer.Stop()
			select {
			case <-active.Done():
			case <-timer.C:
			}
		}
	}()
	return &webhookDrain{active: active, force: force, joined: joined}, func() {
		force(nil)
		<-done
	}
}

// Only an acquired lease follows the lifetime of admitted reviews. Discovery,
// acquisition, reconcilers, sources and runnables keep the normal stop signal.
// Failures in either group must still abort the other. In particular a lease
// loss after SIGTERM must not disappear behind an already cancelled context.
func (d *webhookDrain) renew(parent, work context.Context, cancel context.CancelCauseFunc, election *LeaderElection, api *apiClient, acquired time.Time) time.Time {
	if d == nil {
		return election.renew(work, api, acquired, cancel)
	}
	stop := context.AfterFunc(work, func() {
		if parent.Err() == nil || !errors.Is(context.Cause(parent), context.Canceled) {
			d.force(nil)
		}
	})
	defer stop()
	return election.renew(d.active, api, acquired, func(err error) {
		d.force(err)
		cancel(err)
	})
}
