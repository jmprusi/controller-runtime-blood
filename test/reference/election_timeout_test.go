package main

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"testing/synctest"
	"time"
)

func TestReleaseOnTimeoutOptions(t *testing.T) {
	e := customElection(&memoryElectionLock{})
	if e.ReleaseOnTimeout {
		t.Fatal("enabled by default")
	}
	e.ReleaseOnTimeout = true
	if e.validate(true) == nil {
		t.Fatal("accepted timeout release without cancellation release")
	}
	e.ReleaseOnCancel = true
	if err := e.validate(true); err != nil {
		t.Fatal(err)
	}
}

// A custom store may report the exact cancellation cause, not just
// context.Canceled, or finish a late read despite cancellation.
type interruptedRenewal struct {
	memoryElectionLock
	outcome string
}

func (l *interruptedRenewal) Read(ctx context.Context, ns, name string) (*ElectionRecord, error) {
	outcome := l.outcome
	l.outcome = ""
	if outcome == "" {
		return l.memoryElectionLock.Read(ctx, ns, name)
	}
	<-ctx.Done()
	switch outcome {
	case "late-loss":
		other := *l.current
		other.HolderIdentity = "new-holder"
		return &other, nil
	case "failure":
		return nil, errors.New("backend unavailable")
	case "canceled":
		return nil, ctx.Err()
	default:
		return nil, context.Cause(ctx)
	}
}

func TestReleaseOnTimeoutAfterJoin(t *testing.T) {
	for _, outcome := range []string{"waiting", "cause", "canceled", "failure", "late-loss"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				lock := &interruptedRenewal{}
				e := customElection(lock)
				e.ReleaseOnCancel, e.ReleaseOnTimeout = true, true
				ctx, stop := context.WithCancelCause(context.Background())
				start, err := e.obtain(ctx, nil, false)
				if err != nil {
					t.Fatal(err)
				}
				grace := 500 * time.Millisecond
				if outcome != "waiting" {
					lock.outcome = outcome
					grace += time.Second
				}
				m := Manager{GracefulShutdownTimeout: grace}
				s, _ := m.shutdownBudget(ctx, 0, nil)
				r := leaseRelease{election: e, api: &apiClient{http: &http.Client{}}}
				s.renewal.Go(func() { r.until = e.renew(s.active, nil, start, s.abort) })
				stop(errManagerStopped)
				<-s.active.Done()
				// Simulate joining a protected task after cancellation.
				time.Sleep(50 * time.Millisecond)
				result := s.finish(context.Cause(ctx))
				if result != errGracefulShutdownTimeout || lock.writes != 1 {
					t.Fatalf("release before join or masked failure: %v, writes %d", result, lock.writes)
				}
				r.onCancel(ctx, result)
				want := 2
				if outcome == "failure" || outcome == "late-loss" {
					want = 1
				}
				if lock.writes != want || (lock.current.HolderIdentity == "") != (want == 2) {
					t.Fatalf("got %d writes, want %d", lock.writes, want)
				}
			})
		})
	}
}

func TestReleaseOnTimeoutGuards(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(context.Background())
		stop()
		failed, fail := context.WithCancelCause(context.Background())
		fail(errors.New("manager failed"))
		lock := &memoryElectionLock{}
		e := customElection(lock)
		e.ReleaseOnCancel = true
		if _, err := e.obtain(t.Context(), nil, false); err != nil {
			t.Fatal(err)
		}
		r := leaseRelease{election: e, api: &apiClient{http: &http.Client{}}, until: time.Now().Add(time.Second)}
		r.onCancel(ctx, errGracefulShutdownTimeout)
		r.election.ReleaseOnTimeout = true
		r.onCancel(failed, errGracefulShutdownTimeout)
		r.onCancel(ctx, errors.Join(errGracefulShutdownTimeout, errRenewDeadline))
		r.onCancel(ctx, errors.New(errGracefulShutdownTimeout.Error()))
		r.onCancel(ctx, context.DeadlineExceeded)
		time.Sleep(time.Second)
		r.onCancel(ctx, errGracefulShutdownTimeout)
		if lock.writes != 1 {
			t.Fatal("unauthorized timeout release")
		}
	})
}
