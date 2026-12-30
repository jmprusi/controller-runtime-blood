package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"syscall"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/watch"
)

// Track the stream rather than object retries. A successful connection alone
// isn't progress: only a complete event with a different cursor or a new LIST
// starts another failure budget.
type watchRecovery struct {
	failures int
	idle     int
}

func (r *watchRecovery) next(err error) (time.Duration, bool) {
	const base = 100 * time.Millisecond
	if err == nil {
		// Servers routinely close watches at their timeout. An immediately
		// empty response must not spin or clear a preceding failure.
		delay := base << r.idle
		r.idle = min(5, r.idle+1)
		return delay, true
	}
	var floor time.Duration
	var status *APIError
	if errors.As(err, &status) {
		if apierrors.IsGone(err) || apierrors.IsResourceExpired(err) || apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) ||
			(!status.watchEvent && status.HTTPCode != 0 && !watchRetryCode(status.HTTPCode)) || !watchRetryCode(int(status.Code)) {
			return 0, false
		}
		floor = status.RetryAfter
	} else if !watchTransportFailure(err) {
		return 0, false
	}
	r.failures++
	if r.failures >= 3 {
		return 0, false
	}
	return max(base<<(r.failures-1), floor), true
}

func watchRetryCode(code int) bool {
	return code == 429 || (code >= 500 && code < 600)
}

func watchTransportFailure(err error) bool {
	var network net.Error
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EPIPE) ||
		(errors.As(err, &network) && network.Timeout())
}

// Keep a single result channel open while reconnecting. Workers, delayed
// retries and the dispatcher continue to run even during a long Retry-After.
func (b *Binding) runWatch(ctx context.Context, version, selector string, events chan<- watch.Event) error {
	return b.followWatch(ctx, &version, selector, nil, func(event watch.Event) bool {
		select {
		case events <- event:
			return true
		case <-ctx.Done():
			return false
		}
	})
}

// The caller owns the last committed cursor across watch expirations.
// Private initial events cannot advance it until the boundary is accepted.
func (b *Binding) followWatch(ctx context.Context, version *string, selector string,
	initial func([]*Object, string) bool, deliver func(watch.Event) bool) error {
	if selectedScope(b.resource.Namespace) {
		return fmt.Errorf("watch requires a physical namespace binding")
	}
	query := url.Values{"watch": {"true"}}
	b.selectors.apply(query, selector)
	accept := "application/json"
	if b.metadataOnly {
		accept = metadataAccept
	}
	var retry watchRecovery
	for ctx.Err() == nil {
		attempt := ctx
		var timer *time.Timer
		var cancel context.CancelFunc
		// Streaming LIST needs a terminal bookmark to publish its snapshot.
		// Once it ends, reconnect with the ordinary watch policy.
		if initial != nil || !b.noBookmarks {
			query.Set("allowWatchBookmarks", "true")
		} else {
			query.Del("allowWatchBookmarks")
		}
		if initial != nil {
			query.Set("sendInitialEvents", "true")
			query.Set("resourceVersionMatch", "NotOlderThan")
			attempt, timer, cancel = initialWatchContext(attempt, requestTimeout)
		}
		if *version != "" || initial == nil {
			query.Set("resourceVersion", *version)
		}
		var snapshot initialEvents
		stopped := false
		err := b.api.watchAttempt(attempt, b.path+"?"+query.Encode(), accept, func(in io.Reader) error {
			return watchJSON(in, func(kind string, data, _ json.RawMessage) error {
				obj, err := b.observedObject(data, false, kind == string(watch.Bookmark))
				if err != nil {
					return err
				}
				if obj.ResourceVersion == "" || (kind != string(watch.Bookmark) &&
					(!b.acceptsNamespace(obj.Namespace) || !validObjectName(obj.Name))) {
					return fmt.Errorf("invalid watch object or resourceVersion")
				}
				if initial != nil {
					end, err := snapshot.add(b.resource, watch.EventType(kind), obj)
					if !end || err != nil {
						return err
					}
					if !timer.Stop() {
						return io.EOF
					}
					stopped = !initial(snapshot.items, obj.ResourceVersion)
					initial = nil
					snapshot = initialEvents{}
					query.Del("sendInitialEvents")
					query.Del("resourceVersionMatch")
				} else {
					stopped = !deliver(watch.Event{Type: watch.EventType(kind), Object: obj})
				}
				if stopped {
					return errFeedStopped
				}
				if obj.ResourceVersion != *version {
					*version = obj.ResourceVersion
					retry = watchRecovery{}
				}
				return nil
			})
		})
		if timer != nil {
			timedOut := !timer.Stop() && initial != nil
			cancel()
			if timedOut && ctx.Err() == nil {
				b.reportWatchError(ctx, io.EOF, WatchRelist)
				return io.EOF
			}
		}
		if stopped {
			return errFeedStopped
		}
		if err == errWatchRotation {
			continue
		}
		if initial != nil && fallbackWatchList(err) {
			b.reportWatchError(ctx, err, WatchRelist)
			return err
		}
		delay, again := retry.next(err)
		if !again {
			action := WatchStop
			if apierrors.IsGone(err) || apierrors.IsResourceExpired(err) {
				action = WatchRelist
			}
			b.reportWatchError(ctx, err, action)
			return err
		}
		if err != nil {
			b.reportWatchError(ctx, err, WatchRetry)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	return ctx.Err()
}
