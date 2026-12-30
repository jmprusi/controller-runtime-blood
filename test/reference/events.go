package main

import (
	"context"
	"time"

	v1 "k8s.io/api/core/v1"
	events "k8s.io/api/events/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Each controller owns a bounded queue and a single sender. Only a reference
// and fixed descriptive fields cross the queue, never a resource body.
type eventRecorder struct {
	api      *apiClient
	metrics  *controllerMetrics
	instance string
	pending  chan events.Event
	series   eventSeriesCache
}

func newRecorder(api *apiClient, c *controllerMetrics, election *LeaderElection, seriesMS, batchMS uint64) *eventRecorder {
	instance := c.name
	if election != nil {
		instance = election.Identity
	}
	return &eventRecorder{api: api, metrics: c, instance: instance, pending: make(chan events.Event, 64),
		series: eventSeriesCache{window: time.Duration(seriesMS) * time.Millisecond, interval: time.Duration(batchMS) * time.Millisecond}}
}

// Each registration gets a single drain budget after its workers finish.
// Parent cancellation interrupts outstanding requests immediately.
func (r *eventRecorder) start(ctx context.Context) func() {
	ctx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.send(ctx)
	}()
	return func() {
		close(r.pending)
		timer := time.AfterFunc(time.Second, stop)
		<-done
		timer.Stop()
		stop()
	}
}

func (r *eventRecorder) record(obj *Object) {
	r.enqueue(obj, "Normal", "Reconciled", "Patch", "Patched managed annotations")
}

func (r *eventRecorder) enqueue(obj *Object, category, reason, action, note string) {
	if category != "Normal" && category != "Warning" || len(reason) == 0 || len(reason) > 128 ||
		len(action) == 0 || len(action) > 128 || len(note) > 1024 {
		r.metrics.dropped.Add(1)
		return
	}
	ns := obj.Namespace
	if ns == "" {
		ns = "default"
	}
	name := r.metrics.name
	event := events.Event{
		TypeMeta:   metav1.TypeMeta{APIVersion: "events.k8s.io/v1", Kind: "Event"},
		ObjectMeta: metav1.ObjectMeta{GenerateName: name + "-", Namespace: ns},
		// Keep the monotonic component for series expiry. MicroTime marshals in UTC.
		EventTime:           metav1.NewMicroTime(time.Now()),
		ReportingController: "mirror.blood.dev/" + name, ReportingInstance: r.instance,
		Action: action, Reason: reason, Type: category, Note: note,
		Regarding: v1.ObjectReference{APIVersion: obj.APIVersion, Kind: obj.Kind, Namespace: obj.Namespace, Name: obj.Name, UID: obj.UID, ResourceVersion: obj.ResourceVersion},
	}
	select {
	case r.pending <- event:
	default:
		r.metrics.dropped.Add(1)
	}
}

func (r *eventRecorder) send(ctx context.Context) {
	if r.series.interval != 0 {
		r.sendBatched(ctx)
		return
	}
	for event := range r.pending {
		if ctx.Err() != nil {
			return
		}
		r.deliver(ctx, r.series.prepare(event))
	}
}

func (r *eventRecorder) deliver(ctx context.Context, w eventWrite) {
	if err := r.writeEvent(ctx, w); err != nil {
		r.metrics.failed.Add(1)
	} else {
		r.metrics.sent.Add(1)
	}
}
