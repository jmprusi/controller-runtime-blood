package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"
)

func TestManagerBaseContext(t *testing.T) {
	type key string
	t.Run("scoped-values", func(t *testing.T) {
		parent := context.WithValue(t.Context(), key("run"), "caller")
		n := 0
		m := Manager{BaseContext: func() context.Context {
			n++
			base := context.WithValue(t.Context(), key("run"), "fallback")
			return context.WithValue(base, key("tenant"), n)
		}}
		for i := 1; i <= 2; i++ {
			var scoped context.Context
			err := m.withBaseContext(parent, func(ctx context.Context) error {
				scoped = ctx
				worker, cancel := context.WithTimeout(ctx, time.Hour)
				defer cancel()
				if worker.Value(key("run")) != "caller" || worker.Value(key("tenant")) != i || worker.Value(key("missing")) != nil {
					t.Fatal("wrong context values")
				}
				return nil
			})
			if err != nil || scoped.Err() != context.Canceled || parent.Err() != nil || parent.Value(key("tenant")) != nil {
				t.Fatalf("run %d: %v, worker=%v parent=%v", i, err, scoped, parent)
			}
		}
		if n != 2 {
			t.Fatalf("%d base calls", n)
		}
	})
	for _, which := range []string{"caller", "base"} {
		t.Run(which+"-cause", func(t *testing.T) {
			parent, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			base, end := context.WithCancelCause(t.Context())
			defer end(nil)
			cause := errors.New("stop " + which)
			m := Manager{BaseContext: func() context.Context { return base }}
			err := m.withBaseContext(parent, func(ctx context.Context) error {
				child, done := context.WithCancel(ctx)
				defer done()
				if which == "base" {
					end(cause)
				} else {
					cancel(cause)
				}
				select {
				case <-child.Done():
					return context.Cause(child)
				case <-time.After(2 * time.Second):
					return errors.New("missed cancellation")
				}
			})
			if err != cause {
				t.Fatal(err)
			}
			if (base.Err() == nil) == (parent.Err() == nil) {
				t.Fatal("cancellation escaped its scope")
			}
		})
		t.Run(which+"-deadline", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				early, stop := context.WithTimeout(context.Background(), time.Second)
				defer stop()
				late, cancel := context.WithTimeout(context.Background(), time.Hour)
				defer cancel()
				one, two := early, late
				if which == "base" {
					one, two = late, early
				}
				m := Manager{BaseContext: func() context.Context { return two }}
				err := m.withBaseContext(one, func(ctx context.Context) error {
					d, ok := ctx.Deadline()
					if !ok || time.Until(d) != time.Second {
						return fmt.Errorf("unexpected deadline %v", d)
					}
					<-ctx.Done()
					return context.Cause(ctx)
				})
				if err != context.DeadlineExceeded || late.Err() != nil {
					t.Fatalf("early=%v late=%v", err, late.Err())
				}
			})
		})
	}
	t.Run("bad-or-cancelled", func(t *testing.T) {
		m := Manager{BaseContext: func() context.Context { return nil }}
		start := func(context.Context) error { t.Fatal("started"); return nil }
		if err := m.withBaseContext(t.Context(), start); err == nil {
			t.Fatal("accepted nil context")
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		m.BaseContext = func() context.Context { return ctx }
		if err := m.Run(t.Context()); err != context.Canceled {
			t.Fatalf("run: %v", err)
		}
		if err := m.RunWithWebhookRequests(t.Context(), WebhookServer{}, nil); err != context.Canceled {
			t.Fatalf("webhooks: %v", err)
		}
	})
}
