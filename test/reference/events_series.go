package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"time"

	v1 "k8s.io/api/core/v1"
	events "k8s.io/api/events/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

const maxEventSeries = 256

func (m Manager) validateEventSeries() error {
	if m.EventSeriesMS > 86400000 || m.EventSeriesMS != 0 && !m.RecordEvents {
		return fmt.Errorf("--event-series-ms must be 1..86400000 and requires --record-events")
	}
	if m.EventBatchMS > m.EventSeriesMS {
		return fmt.Errorf("--event-batch-ms requires --event-series-ms and must not exceed it")
	}
	return nil
}

type eventSeriesKey struct {
	regarding                                            v1.ObjectReference
	controller, instance, category, reason, action, note string
}

func seriesKey(e events.Event) eventSeriesKey {
	ref := e.Regarding
	ref.ResourceVersion = ""
	return eventSeriesKey{ref, e.ReportingController, e.ReportingInstance, e.Type, e.Reason, e.Action, e.Note}
}

type seriesRecord struct {
	name, version string
	uid           types.UID
	count         int32
	observed      time.Time
	stamp         time.Time
	order         uint64
}

// Only the sender reads or writes this cache. Taking a record before the
// request ensures a failed or ambiguous response cannot leave a stale target.
type eventSeriesCache struct {
	window   time.Duration
	entries  map[eventSeriesKey]seriesRecord
	order    uint64
	interval time.Duration
	pending  map[eventSeriesKey]*eventBatch
	queue    []*eventBatch
}

func (c *eventSeriesCache) take(key eventSeriesKey, now time.Time) seriesRecord {
	prev, found := c.entries[key]
	if found {
		delete(c.entries, key)
		if age := now.Sub(prev.observed); age >= 0 && age < c.window && prev.count < math.MaxInt32 {
			return prev
		}
	}
	return seriesRecord{}
}

func (c *eventSeriesCache) put(key eventSeriesKey, record seriesRecord) {
	if c.entries == nil {
		c.entries = make(map[eventSeriesKey]seriesRecord)
	}
	if len(c.entries)+len(c.pending) >= maxEventSeries {
		var oldest eventSeriesKey
		var order uint64 = math.MaxUint64
		for k, v := range c.entries {
			if v.order < order {
				oldest, order = k, v.order
			}
		}
		delete(c.entries, oldest)
	}
	c.order++
	record.order = c.order
	c.entries[key] = record
}

type seriesPatch struct {
	Metadata struct {
		Version string `json:"resourceVersion"`
	} `json:"metadata"`
	Series events.EventSeries `json:"series"`
}

func matchesRecordedEvent(e, reply events.Event) bool {
	ref, got := e.Regarding, reply.Regarding
	return (got.UID == "" || got.UID == ref.UID) &&
		(got.APIVersion == "" || got.APIVersion == ref.APIVersion) &&
		(got.Kind == "" || got.Kind == ref.Kind) &&
		(got.Namespace == "" || got.Namespace == ref.Namespace) &&
		(got.Name == "" || got.Name == ref.Name) &&
		(reply.ReportingController == "" || reply.ReportingController == e.ReportingController) &&
		(reply.ReportingInstance == "" || reply.ReportingInstance == e.ReportingInstance) &&
		(reply.Type == "" || reply.Type == e.Type) &&
		(reply.Reason == "" || reply.Reason == e.Reason) &&
		(reply.Action == "" || reply.Action == e.Action) &&
		(reply.Note == "" || reply.Note == e.Note)
}

func (c *eventSeriesCache) accept(w eventWrite, data []byte) {
	e, prev := w.event, w.prev
	var reply events.Event
	if json.Unmarshal(data, &reply) != nil || reply.Kind != "Event" || reply.APIVersion != "events.k8s.io/v1" ||
		reply.Namespace != e.Namespace || len(validation.IsDNS1123Subdomain(reply.Name)) != 0 ||
		reply.UID == "" || reply.ResourceVersion == "" || !matchesRecordedEvent(e, reply) {
		return
	}
	if prev.count != 0 && (prev.name != reply.Name || prev.uid != reply.UID || prev.version == reply.ResourceVersion) {
		return
	}
	if reply.Series != nil && (prev.count == 0 || reply.Series.Count != w.count) {
		return
	}
	c.put(seriesKey(e), seriesRecord{name: reply.Name, uid: reply.UID, version: reply.ResourceVersion,
		count: w.count, observed: w.observed, stamp: e.EventTime.Time})
}

type eventWrite struct {
	event    events.Event
	prev     seriesRecord
	count    int32
	observed time.Time
}

func (c *eventSeriesCache) prepare(e events.Event) eventWrite {
	w := eventWrite{event: e, count: 1, observed: e.EventTime.Time}
	if c.window > 0 && e.Regarding.UID != "" {
		key := seriesKey(e)
		if c.interval != 0 && w.observed.Before(c.entries[key].observed) {
			// A worker can be descheduled between timestamping and sending.
			w.observed = c.entries[key].observed
		}
		w.prev = c.take(key, w.observed)
		w.count = w.prev.count + 1
		if c.interval != 0 && w.prev.stamp.UTC().After(e.EventTime.Time.UTC()) {
			w.event.EventTime.Time = w.prev.stamp
		}
	}
	return w
}

func (r *eventRecorder) writeEvent(ctx context.Context, w eventWrite) error {
	e, prev := w.event, w.prev
	path := "/apis/events.k8s.io/v1/namespaces/" + e.Namespace + "/events"
	method, media := http.MethodPost, "application/json"
	var payload any = e
	aggregate := r.series.window > 0 && e.Regarding.UID != ""
	if prev.count > 0 {
		method, media, path = http.MethodPatch, "application/merge-patch+json", path+"/"+prev.name
		patch := seriesPatch{Series: events.EventSeries{Count: w.count, LastObservedTime: e.EventTime}}
		patch.Metadata.Version = prev.version
		payload = patch
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	data, err := r.api.call(ctx, method, path, media, body, nil)
	if aggregate && err == nil {
		r.series.accept(w, data)
	}
	return err
}
