package main

import (
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
)

func TestInformerHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	h := newInformerHandoff()
	row := func(uid, rv string) *Object {
		return &Object{ObjectMeta: metav1.ObjectMeta{Name: "child", Namespace: "dev", UID: types.UID(uid), ResourceVersion: rv}}
	}
	h.update(ctx, informerUpdate{items: []*Object{row("old", "1")}, version: "2"})
	h.update(ctx, informerUpdate{expired: true})
	// A buffered ready signal must not let an expired snapshot escape.
	aborted, cancelled := context.WithCancel(ctx)
	cancelled()
	if _, _, err := h.join(aborted); !errors.Is(err, context.Canceled) {
		t.Fatalf("expired join %v", err)
	}
	h.update(ctx, informerUpdate{items: []*Object{row("new", "3")}, version: "4"})
	h.update(ctx, informerUpdate{event: watch.Event{Type: watch.Deleted, Object: row("old", "5")}})
	got, rv, err := h.join(ctx)
	if err != nil || rv != "5" || len(got) != 1 || got[0].UID != "new" {
		t.Fatalf("takeover got %+v version %q, err=%v", got, rv, err)
	}
	if _, _, err := h.join(ctx); err == nil {
		t.Fatal("joined twice")
	}
	if h.objects != nil {
		t.Fatal("retained a duplicate snapshot after activation")
	}
	h.update(ctx, informerUpdate{event: watch.Event{Type: watch.Modified, Object: row("new", "6")}})
	select {
	case u := <-h.updates:
		if u.event.Object.(*Object).ResourceVersion != "6" || got[0].ResourceVersion != "3" {
			t.Fatal("next event was lost or modified the snapshot")
		}
	case <-ctx.Done():
		t.Fatal("no post-activation event")
	}
}
