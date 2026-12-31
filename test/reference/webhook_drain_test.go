package main

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"
)

func TestWebhookDrainBoundary(t *testing.T) {
	for name, cause := range map[string]error{
		"signal":   fmt.Errorf("signal: %w", context.Canceled),
		"handle":   errManagerStopped,
		"caller":   context.Canceled,
		"deadline": context.DeadlineExceeded,
		"lost":     errRenewDeadline,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				type key struct{}
				ctx, cancel := context.WithCancelCause(context.WithValue(context.Background(), key{}, "value"))
				drain, join := drainWebhookRequests(ctx, time.Second, nil)
				active := drain.active
				defer join()
				if active.Value(key{}) != "value" {
					t.Fatal("request context lost manager values")
				}
				start := time.Now()
				cancel(cause)
				<-active.Done()
				want := time.Second
				if name == "lost" || name == "deadline" {
					want = 0
				}
				if got := time.Since(start); got != want {
					t.Fatalf("drained for %v, want %v", got, want)
				}
			})
		})
	}
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		_, join := drainWebhookRequests(ctx, time.Minute, nil)
		start := time.Now()
		cancel()
		synctest.Wait()
		join()
		if !time.Now().Equal(start) {
			t.Fatal("waited for the deadline after the last peer exited")
		}
	})
}

func TestWebhookDrainOptions(t *testing.T) {
	argv := []string{"--webhook-bind-address=127.0.0.1:12345", "--tls-cert-file=cert", "--tls-key-file=key", "--webhook-drain-ms=60000"}
	cfg, rest, err := operatorWebhookFlags(argv)
	if err != nil || len(rest) != 0 || cfg.DrainTimeout != time.Minute {
		t.Fatalf("unexpected settings %v %v", cfg, err)
	}
	if err := cfg.ServeRequests(t.Context(), nil); err == nil || err.Error() != "webhook drain requires a co-hosted manager" {
		t.Fatalf("standalone drain accepted: %v", err)
	}
	for _, bad := range []time.Duration{-time.Nanosecond, time.Minute + time.Nanosecond} {
		cfg.DrainTimeout = bad
		if _, _, err := cfg.listen(nil, nil); err == nil || err.Error() != "invalid webhook drain timeout" {
			t.Fatalf("invalid drain accepted: %v", err)
		}
	}
}

func TestWebhookDrainReadiness(t *testing.T) {
	stopping := make(chan struct{})
	state := &lifecycle{all: 1, stopping: stopping}
	state.setReady(0, true)
	if !state.probeStatus(false).CachesSynced {
		t.Fatal("synced controller should be ready")
	}
	close(stopping)
	state.setReady(0, true)
	if state.probeStatus(false).CachesSynced || state.readyMask() != 0 {
		t.Fatal("late sync should not restore readiness after stop")
	}
}

func TestWebhookDrainRenewal(t *testing.T) {
	for _, outcome := range []string{"complete", "lost", "controller-failure"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				lock := &memoryElectionLock{}
				if outcome == "lost" {
					lock.ack = func(record *ElectionRecord) {
						if lock.writes == 8 {
							record.HolderIdentity = "successor"
						}
					}
				}
				e := customElection(lock)
				parent, stop := context.WithCancel(context.Background())
				defer stop()
				work, fail := context.WithCancelCause(parent)
				defer fail(nil)
				start, err := e.obtain(work, nil, false)
				if err != nil {
					t.Fatal(err)
				}
				d, join := drainWebhookRequests(parent, 15*time.Second, nil)
				defer join()
				deadline := make(chan time.Time, 1)
				go func() { deadline <- d.renew(parent, work, fail, &e, nil, start) }()
				synctest.Wait()
				if outcome == "controller-failure" {
					fail(fmt.Errorf("other work failed"))
					<-d.active.Done()
					<-deadline
					if !time.Now().Equal(start) || lock.writes != 1 {
						t.Fatal("renewal not cancelled immediately on controller failure")
					}
					return
				}
				stop()
				time.Sleep(6*time.Second + time.Millisecond)
				synctest.Wait()
				if d.active.Err() != nil {
					t.Fatal("acquired lease no longer renewed while draining")
				}
				if outcome == "lost" {
					until := <-deadline
					if lock.writes != 8 || !until.IsZero() || context.Cause(d.active) == nil || context.Cause(d.active) == context.Canceled {
						t.Fatal("lease loss hidden by shutdown")
					}
					return
				}
				d.force(nil)
				if until := <-deadline; lock.writes != 7 || !until.Equal(start.Add(11*time.Second)) {
					t.Fatalf("release retained a stale deadline: %v", until)
				}
			})
		})
	}
}
