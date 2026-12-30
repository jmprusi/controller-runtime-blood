//go:build offline

package integration

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"

	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

type blockedRegistration struct {
	foreignInformer
	began, resume chan struct{}
}

func (f *blockedRegistration) AddEventHandlerWithOptions(h toolscache.ResourceEventHandler, opts toolscache.HandlerOptions) (toolscache.ResourceEventHandlerRegistration, error) {
	close(f.began)
	<-f.resume
	return f.foreignInformer.AddEventHandlerWithOptions(h, opts)
}

// The pinned controller calls Start synchronously for a running controller.
// A successful late Watch guarantees attachment, not the first event or
// informer synchronization. An attachment failure belongs to the caller.
func TestLateInformer(t *testing.T) {
	for _, mode := range []string{"accepted", "rejected"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var seen []string
				ctl := syncController(t, false, &seen)
				events := handler.TypedFuncs[string, string]{
					CreateFunc: func(_ context.Context, e event.TypedCreateEvent[string], q triggerQueue) { q.Add(e.Object) },
				}
				startup := &foreignInformer{}
				if err := ctl.Watch(&source.TypedInformer[string, string]{Informer: startup, Handler: events}); err != nil || startup.handler != nil {
					t.Fatalf("premature startup registration: %v", err)
				}
				stopped := make(chan error, 1)
				go func() { stopped <- ctl.Start(ctx) }()
				synctest.Wait()
				if startup.handler == nil {
					t.Fatal("startup source never attached")
				}
				late := &blockedRegistration{began: make(chan struct{}), resume: make(chan struct{})}
				rejected := errors.New("attachment denied")
				if mode == "rejected" {
					late.reject = rejected
				}
				answer := make(chan error, 1)
				go func() { answer <- ctl.Watch(&source.TypedInformer[string, string]{Informer: late, Handler: events}) }()
				<-late.began
				startup.handler.OnAdd("first", false)
				synctest.Wait()
				if len(answer) != 0 || !slices.Equal(seen, []string{"first"}) {
					t.Errorf("while registering, replies %d, reconciled %v", len(answer), seen)
				}
				close(late.resume)
				err := <-answer
				if mode == "rejected" {
					if !errors.Is(err, rejected) || late.handler != nil {
						t.Fatalf("late rejection: %v, registered: %v", err, late.handler != nil)
					}
				} else {
					if err != nil || late.handler == nil || late.reg.syncChecks != 0 {
						t.Fatalf("late registration %v, sync queries %d", err, late.reg.syncChecks)
					}
					late.handler.OnAdd("second", true)
					synctest.Wait()
				}
				startup.handler.OnAdd("last", false)
				synctest.Wait()
				want := []string{"first", "last"}
				if mode == "accepted" {
					want = []string{"first", "second", "last"}
				}
				if !slices.Equal(seen, want) {
					t.Fatalf("got %v, want %v", seen, want)
				}
				cancel()
				if err := <-stopped; err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}
