package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

// LeaderElection protects all registrations together. Durations are seconds.
// Identity must uniquely identify this manager replica.
type LeaderElection struct {
	Namespace, ID, Identity                   string
	LeaseDuration, RenewDeadline, RetryPeriod int32
	// ReleaseOnCancel permits a successor to start promptly after a graceful
	// stop. All protected work must finish before its manager callback returns.
	ReleaseOnCancel bool
	// ReleaseOnTimeout also opts into voluntary release when a requested
	// graceful stop exhausts its budget. The manager still returns the timeout
	// and joins all protected work before trying to release. Requires ReleaseOnCancel.
	ReleaseOnTimeout bool
	// Warmup starts static caches, event sources and queues during election.
	// Reconciliation and periodic work wait for leadership and cache sync.
	Warmup bool
	// Labels are written on create, takeover, renewal and voluntary release.
	// Unrelated labels already on the Lease are preserved by merge patch.
	Labels map[string]string
	// Config directs Lease operations to a separate client. A nil Config
	// preserves the first registration's endpoint and authentication.
	Config *ElectionClientConfig
	// ConfigMapLock selects a ConfigMap annotation instead of a Lease.
	// Every participant must use the same lock, namespace and ID.
	ConfigMapLock bool
	// Lock supplies an application-owned store. It owns its own connection,
	// so it cannot be combined with Config or ConfigMapLock.
	Lock ElectionLock
}

func (e LeaderElection) validate(watch bool) error {
	if e.ReleaseOnTimeout && !e.ReleaseOnCancel {
		return fmt.Errorf("--leader-election-release-on-timeout requires --leader-election-release-on-cancel")
	}
	if e.Lock != nil && (e.ConfigMapLock || e.Config != nil) {
		return fmt.Errorf("custom election lock cannot be combined with a built-in lock or election client")
	}
	if !watch || len(validation.IsDNS1123Label(e.Namespace)) != 0 || len(validation.IsDNS1123Label(e.Identity)) != 0 ||
		len(validation.IsDNS1123Subdomain(e.ID)) != 0 {
		return fmt.Errorf("leader election requires --watch, a namespace, a Lease name and a replica identity")
	}
	if e.RetryPeriod <= 0 || e.LeaseDuration <= e.RenewDeadline || e.RenewDeadline <= e.RetryPeriod {
		return fmt.Errorf("expected lease-duration > renew-deadline > retry-period > 0")
	}
	for key, value := range e.Labels {
		if len(validation.IsQualifiedName(key)) != 0 || len(validation.IsValidLabelValue(value)) != 0 {
			return fmt.Errorf("invalid leader election label")
		}
	}
	return nil
}

func leaseRetry(err error) bool {
	var op *net.OpError
	var timeout net.Error
	return retryable(err) || errors.As(err, &op) || errors.As(err, &timeout) && timeout.Timeout() ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func (e LeaderElection) wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-time.After(time.Second * time.Duration(e.RetryPeriod)):
		return nil
	}
}

// The runtime can deliver the deadline alarm after a retry timer. Check
// the clock at each renewal I/O boundary, independently of cancellation.
func checkLeaseWindow(ctx context.Context, now time.Time) error {
	if until, ok := ctx.Deadline(); ok && !now.Before(until) {
		return errRenewDeadline
	}
	return context.Cause(ctx)
}

// Judge expiry exclusively by elapsed local time. Any record change restarts
// the observation period, even when a prior process used the same identity.
func (e LeaderElection) obtain(ctx context.Context, api *apiClient, renewing bool) (time.Time, error) {
	var observed *lease
	var since time.Time
	for first := true; ; first = false {
		if renewing || !first {
			if err := e.wait(ctx); err != nil {
				return time.Time{}, err
			}
		}
		start := time.Now()
		if renewing {
			if err := checkLeaseWindow(ctx, start); err != nil {
				return time.Time{}, err
			}
		}
		current, err := e.read(ctx, api)
		if err == nil {
			if renewing {
				// A GET that finishes on the same turn as a graceful timeout
				// must still disarm release if it exposed a different owner.
				if current == nil || current.Spec.Holder != e.Identity {
					return time.Time{}, fmt.Errorf("leadership lost: Lease absent or holder changed")
				}
				if err := checkLeaseWindow(ctx, time.Now()); err != nil {
					return time.Time{}, err
				}
			} else if current != nil && current.Spec.Holder != "" {
				if observed == nil || current.Metadata.Version != observed.Metadata.Version || *current.Spec != *observed.Spec {
					observed, since = current, time.Now()
				}
				if time.Since(since) < time.Duration(current.Spec.Duration)*time.Second {
					continue
				}
			} else {
				observed = nil
			}
			err = e.write(ctx, api, current, renewing)
			if err == nil {
				if time.Since(start) >= time.Duration(e.RenewDeadline)*time.Second {
					return time.Time{}, errRenewDeadline
				}
				return start, nil
			}
		}
		if !leaseRetry(err) {
			return time.Time{}, e.clientError("request", err)
		}
	}
}

var errRenewDeadline = errors.New("leadership lost: renewal deadline exceeded")

// An independent timer cancels controller work even if Lease I/O stalls.
// Measure from the start of the last successful attempt, including its GET.
func (e LeaderElection) renew(ctx context.Context, api *apiClient, start time.Time, cancel context.CancelCauseFunc) time.Time {
	for {
		until := start.Add(time.Duration(e.RenewDeadline) * time.Second)
		deadline, stop := context.WithDeadline(ctx, until)
		alarm := context.AfterFunc(deadline, func() {
			if deadline.Err() == context.DeadlineExceeded {
				cancel(fmt.Errorf("leader election: %w", errRenewDeadline))
			}
		})
		next, err := e.obtain(deadline, api, true)
		alarm()
		stop()
		if !time.Now().Before(until) {
			err = errRenewDeadline
		}
		if err != nil {
			// Only a canceled renewal can hand an unexpired lease to the
			// manager on shutdown. Loss and validation failures disarm it.
			// A wait returns context.Cause, whereas an interrupted transport
			// may return context.Canceled. Never forward a different failure.
			timeout := e.ReleaseOnTimeout && context.Cause(ctx) == errGracefulShutdownTimeout && errors.Is(err, errGracefulShutdownTimeout)
			if ctx.Err() == context.Canceled && (errors.Is(err, context.Canceled) || timeout) {
				return until
			}
			cancel(fmt.Errorf("leader election: %w", err))
			return time.Time{}
		}
		start = next
	}
}
