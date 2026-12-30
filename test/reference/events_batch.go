package main

import (
	"context"
	"math"
	"slices"
	"time"

	events "k8s.io/api/events/v1"
)

// Pending writes own their series record until the server confirms the PATCH.
// Deadlines are fixed on the first buffered repeat and therefore FIFO.
const maxEventBatches = 64

type eventBatch struct {
	write eventWrite
	due   time.Time
}

func (r *eventRecorder) flushBatch(ctx context.Context, b *eventBatch) {
	c := &r.series
	delete(c.pending, seriesKey(b.write.event))
	i := slices.Index(c.queue, b)
	c.queue = slices.Delete(c.queue, i, i+1)
	r.deliver(ctx, b.write)
}

func (r *eventRecorder) stageEvent(ctx context.Context, e events.Event, now time.Time) {
	c := &r.series
	// A receive and the timer can become ready together.
	for len(c.queue) != 0 && !now.Before(c.queue[0].due) {
		r.flushBatch(ctx, c.queue[0])
		if ctx.Err() != nil {
			return
		}
	}
	key := seriesKey(e)
	if b := c.pending[key]; b != nil {
		w := &b.write
		stamp := e.EventTime.Time
		if w.count < math.MaxInt32 && stamp.Sub(w.observed) < c.window {
			w.count++
			// Compare monotonic times for expiry and wall times for the wire.
			if stamp.After(w.observed) {
				w.observed = stamp
			}
			if stamp.UTC().After(w.event.EventTime.Time.UTC()) {
				w.event.EventTime = e.EventTime
			}
			return
		}
		// Commit the old series before a new POST for the same key.
		r.flushBatch(ctx, b)
		if ctx.Err() != nil {
			return
		}
	}
	w := c.prepare(e)
	// Establish the event and announce the series (count=2) immediately.
	if w.count <= 2 {
		r.deliver(ctx, w)
		return
	}
	if len(c.queue) == maxEventBatches {
		r.flushBatch(ctx, c.queue[0])
	}
	if c.pending == nil {
		c.pending = make(map[eventSeriesKey]*eventBatch)
	}
	b := &eventBatch{write: w, due: now.Add(c.interval)}
	c.pending[key] = b
	c.queue = append(c.queue, b)
}

// One timer per sender. Check the deadline before each receive so a busy
// worker queue cannot starve the oldest batch. A clean close drains now
// within the existing recorder deadline, cancellation discards the backlog.
func (r *eventRecorder) sendBatched(ctx context.Context) {
	timer := time.NewTimer(r.series.interval)
	defer timer.Stop()
	for ctx.Err() == nil {
		var due <-chan time.Time
		if len(r.series.queue) != 0 {
			first := r.series.queue[0]
			left := time.Until(first.due)
			if left <= 0 {
				r.flushBatch(ctx, first)
				continue
			}
			timer.Reset(left)
			due = timer.C
		}
		select {
		case <-ctx.Done():
			return
		case <-due:
		case e, ok := <-r.pending:
			if !ok {
				for len(r.series.queue) > 0 && ctx.Err() == nil {
					r.flushBatch(ctx, r.series.queue[0])
				}
				return
			}
			if ctx.Err() == nil {
				r.stageEvent(ctx, e, time.Now())
			}
		}
	}
}
