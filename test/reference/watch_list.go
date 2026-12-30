package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

// Each attempt owns its private, unpublished snapshot. Reconnects before
// the bookmark always start from scratch, never from an individual item's RV.
type initialEvents struct {
	seen  map[string]bool
	items []*Object
}

func (s *initialEvents) add(r Resource, kind watch.EventType, obj *Object) (bool, error) {
	switch kind {
	case watch.Bookmark:
		return obj.Annotations[metav1.InitialEventsAnnotationKey] == "true", nil
	case watch.Added:
		key := r.key(obj.Namespace, obj.Name)
		if s.seen[key] {
			return false, fmt.Errorf("duplicate streaming snapshot key")
		}
		if s.seen == nil {
			s.seen = map[string]bool{}
		}
		s.seen[key] = true
		s.items = append(s.items, obj)
		return false, nil
	default:
		return false, fmt.Errorf("unexpected event before initial-events-end")
	}
}

// A successful bookmark must release the deadline without closing the
// connection. Using a context deadline here would interrupt the live stream.
func initialWatchContext(ctx context.Context, timeout time.Duration) (context.Context, *time.Timer, context.CancelFunc) {
	attempt, cancel := context.WithCancel(ctx)
	timer := time.AfterFunc(timeout, cancel)
	return attempt, timer, cancel
}

func fallbackWatchList(err error) bool {
	var status *APIError
	if errors.As(err, &status) {
		if status.HTTPCode == http.StatusUnauthorized || status.HTTPCode == http.StatusForbidden ||
			apierrors.IsUnauthorized(err) || apierrors.IsForbidden(err) {
			return false
		}
		return status.HTTPCode == http.StatusBadRequest || status.HTTPCode == http.StatusUnprocessableEntity ||
			apierrors.IsGone(err) || apierrors.IsResourceExpired(err)
	}
	return err == nil || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// Only the first snapshot joins the manager's startup barrier. After an
// established watch expires, atomically replace just this feed when the
// next stream delivers its initial-events-end bookmark.
func (b *Binding) watchListFeed(ctx context.Context, level int, initial func([]*Object) bool, emit func(informerUpdate) bool) error {
	synced := false
	publish := func(items []*Object, version string) bool {
		if synced {
			return emit(informerUpdate{items: items, version: version})
		}
		synced = initial(items)
		return synced
	}
	deliver := func(event watch.Event) bool {
		return event.Type == watch.Bookmark || emit(informerUpdate{event: event})
	}
	var cursor string
	for {
		committed := false
		err := b.followWatch(ctx, &cursor, b.informerSelector(level), func(items []*Object, version string) bool {
			committed = publish(items, version)
			return committed
		}, deliver)
		if ctx.Err() != nil || errors.Is(err, errFeedStopped) {
			return nil
		}
		if !fallbackWatchList(err) {
			return err
		}
		expired := apierrors.IsGone(err) || apierrors.IsResourceExpired(err)
		if committed {
			if !expired {
				return err
			}
			if !emit(informerUpdate{expired: true}) {
				return nil
			}
			continue
		}
		// If even NotOlderThan cannot serve the last known cursor, try
		// one fresh streaming snapshot without it. A second rejection,
		// unsupported request or incomplete snapshot uses LIST+WATCH.
		if cursor != "" && expired {
			cursor = ""
			continue
		}
		items, version, err := b.snapshot(ctx, level)
		if err != nil {
			return err
		}
		if !publish(items, version) {
			return nil
		}
		return b.stream(ctx, level, version, emit)
	}
}

var errFeedStopped = errors.New("informer feed stopped")
