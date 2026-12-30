package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"
)

func TestGracefulShutdownOptions(t *testing.T) {
	const prefix = "--graceful-shutdown-timeout-ms="
	for _, v := range []string{"", "-1", "+1", "0", "300001", "0.5", "1s", " 1", "1_0", "429496729600"} {
		var m Manager
		if _, err := managerFlags(&m, []string{prefix + v}); err == nil {
			t.Fatalf("accepted %q", v)
		}
	}
	for value, want := range map[string]time.Duration{"1": time.Millisecond, "300000": 5 * time.Minute} {
		var m Manager
		if rest, err := managerFlags(&m, []string{prefix + value}); err != nil || len(rest) != 0 || m.GracefulShutdownTimeout != want {
			t.Fatalf("parse %q: duration=%v err=%v rest=%v", value, m.GracefulShutdownTimeout, err, rest)
		}
		if m.validateGracefulShutdown() == nil {
			t.Fatal("accepted one-shot")
		}
		m.Options.Watch = true
		if err := m.validateGracefulShutdown(); err != nil {
			t.Fatal(err)
		}
		if _, err := managerFlags(&m, []string{prefix + value}); err == nil {
			t.Fatal("accepted duplicate")
		}
	}
	for _, bad := range []time.Duration{-time.Nanosecond, 5*time.Minute + 1} {
		m := Manager{Options: RunOptions{Watch: true}, GracefulShutdownTimeout: bad}
		if m.validateGracefulShutdown() == nil {
			t.Fatal("invalid duration accepted")
		}
	}
	if s, d := (Manager{}).shutdownBudget(t.Context(), 0, nil); s != nil || d != nil {
		t.Fatal("allocated disabled shutdown budget")
	}
}

func TestGracefulShutdownBudget(t *testing.T) {
	for _, tc := range []struct {
		name  string
		local time.Duration
		first time.Duration
	}{
		{"global-only", 0, 5 * time.Second},
		{"equal", 5 * time.Second, 5 * time.Second},
		{"later-local", 8 * time.Second, 5 * time.Second},
		{"earlier-local", 2 * time.Second, 2 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := Manager{GracefulShutdownTimeout: 5 * time.Second}
				ctx, cancel := context.WithCancelCause(context.Background())
				s, d := m.shutdownBudget(ctx, tc.local, make(chan struct{}))
				time.Sleep(time.Hour)
				if d.active.Err() != nil || s.active.Err() != nil {
					t.Fatal("grace started before stop")
				}
				start := time.Now()
				cancel(errManagerStopped)
				<-d.active.Done()
				if elapsed := time.Since(start); elapsed != tc.first {
					t.Fatal(elapsed)
				}
				if tc.first < m.GracefulShutdownTimeout && s.active.Err() != nil {
					t.Fatal("local cap stopped manager-wide grace")
				}
				// Worker cleanup after the local deadline has only the remaining time.
				<-s.active.Done()
				if elapsed := time.Since(start); elapsed != m.GracefulShutdownTimeout {
					t.Fatal(elapsed)
				}
				if err := s.finish(errManagerStopped); err != errGracefulShutdownTimeout {
					t.Fatalf("got %v", err)
				}
			})
		})
	}
}

func TestGracefulShutdownLeaseDuringWorkerJoin(t *testing.T) {
	for _, webhook := range []bool{false, true} {
		t.Run(fmt.Sprintf("webhook-%t", webhook), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				lock := &memoryElectionLock{}
				e := customElection(lock)
				m := Manager{GracefulShutdownTimeout: 15 * time.Second}
				ctx, stop := context.WithCancel(context.Background())
				defer stop()
				var ended chan struct{}
				if webhook {
					ended = make(chan struct{})
				}
				s, d := m.shutdownBudget(ctx, 2*time.Second, ended)
				start, err := e.obtain(ctx, nil, false)
				if err != nil {
					t.Fatal(err)
				}
				var until time.Time
				s.renewal.Go(func() { until = e.renew(s.active, nil, start, s.abort) })
				synctest.Wait()
				stop()
				if webhook {
					<-d.active.Done()
					close(ended)
				}
				// Cleanup can outlive the local HTTP cap and initial Lease.
				time.Sleep(time.Until(start.Add(6*time.Second + time.Millisecond)))
				synctest.Wait()
				finish := time.Now()
				if err := s.finish(ctx.Err()); err != context.Canceled {
					t.Fatalf("unexpected result %v", err)
				}
				if time.Now() != finish || lock.writes != 7 || !until.Equal(start.Add(11*time.Second)) {
					t.Fatalf("writes %d, until %v", lock.writes, until)
				}
			})
		})
	}
}

func TestGracefulShutdownFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := Manager{GracefulShutdownTimeout: time.Minute}
		ctx, stop := context.WithCancelCause(context.Background())
		s, d := m.shutdownBudget(ctx, 0, make(chan struct{}))
		start := time.Now()
		stop(context.DeadlineExceeded)
		<-d.active.Done()
		if err := s.finish(context.DeadlineExceeded); err != context.DeadlineExceeded || time.Now() != start {
			t.Fatal("caller deadline masked or delayed")
		}
		ctx, stop = context.WithCancelCause(context.Background())
		s, d = m.shutdownBudget(ctx, 0, make(chan struct{}))
		stop(errManagerStopped)
		s.abort(errRenewDeadline)
		<-d.active.Done()
		if err := s.finish(errManagerStopped); !errors.Is(err, errRenewDeadline) || time.Now() != start {
			t.Fatal("renewal loss masked or delayed")
		}
	})
}
