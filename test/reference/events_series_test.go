package main

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	events "k8s.io/api/events/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func sampleSeriesEvent() events.Event {
	return events.Event{
		TypeMeta:   metav1.TypeMeta{APIVersion: "events.k8s.io/v1", Kind: "Event"},
		ObjectMeta: metav1.ObjectMeta{Namespace: "dev", GenerateName: "watcher-"},
		Regarding:  v1.ObjectReference{APIVersion: "v1", Kind: "Pod", Name: "demo", Namespace: "dev", UID: "original", ResourceVersion: "1"},
		EventTime:  metav1.NewMicroTime(time.Now()), ReportingController: "mirror.blood.dev/watcher", ReportingInstance: "a",
		Action: "Patch", Type: "Normal", Reason: "Updated", Note: "Patched",
	}
}

func TestEventSeriesGrouping(t *testing.T) {
	e := sampleSeriesEvent()
	key := seriesKey(e)
	e.Regarding.ResourceVersion = "33"
	if seriesKey(e) != key {
		t.Fatal("regarding resourceVersion split the series")
	}
	for i, change := range []func(*events.Event){
		func(e *events.Event) { e.Regarding.APIVersion = "v2" },
		func(e *events.Event) { e.Regarding.Kind = "Node" },
		func(e *events.Event) { e.Regarding.Name = "changed" },
		func(e *events.Event) { e.Regarding.Namespace = "prod" },
		func(e *events.Event) { e.Regarding.UID = "replacement" },
		func(e *events.Event) { e.ReportingController = "other" },
		func(e *events.Event) { e.ReportingInstance = "b" },
		func(e *events.Event) { e.Action = "Apply" },
		func(e *events.Event) { e.Type = "Warning" },
		func(e *events.Event) { e.Reason = "Deleted" },
		func(e *events.Event) { e.Note = "Changed" },
	} {
		other := e
		change(&other)
		if seriesKey(other) == key {
			t.Errorf("different event %d joined the series", i)
		}
	}
}

func TestEventSeriesBoundedCache(t *testing.T) {
	cache := eventSeriesCache{window: time.Second}
	now := time.Now()
	key := func(i int) eventSeriesKey { return eventSeriesKey{note: fmt.Sprint(i)} }
	for i := 0; i < maxEventSeries; i++ {
		cache.put(key(i), seriesRecord{observed: now, count: 1})
	}
	cache.put(key(0), cache.take(key(0), now))
	cache.put(key(maxEventSeries), seriesRecord{observed: now, count: 1})
	if len(cache.entries) != maxEventSeries || cache.take(key(1), now).count != 0 || cache.take(key(0), now).count != 1 {
		t.Fatal("cache should evict only its least recently used series")
	}
	if cache.take(key(2), now.Add(time.Second)).count != 0 || cache.take(key(3), now.Add(-time.Millisecond)).count != 0 {
		t.Fatal("expired or out-of-order observations must start afresh")
	}
	cache.put(key(2), seriesRecord{observed: now, count: math.MaxInt32})
	if cache.take(key(2), now).count != 0 {
		t.Fatal("overflows event series count")
	}
}

func TestEventSeriesAmbiguousReply(t *testing.T) {
	const ok = `{"apiVersion":"events.k8s.io/v1","kind":"Event","metadata":{"name":"watcher-ok","namespace":"dev","uid":"event-a","resourceVersion":"23"}}`
	e := sampleSeriesEvent()
	prev := seriesRecord{name: "watcher-ok", uid: "event-a", version: "22", count: 1}
	for i, data := range []string{
		`{}`,
		`{"apiVersion":"events.k8s.io/v1","kind":"Event","metadata":{"name":"../events","namespace":"dev","uid":"event-a","resourceVersion":"23"}}`,
		ok[:len(ok)-1] + `,"regarding":{"uid":"replaced"}}`,
		ok[:len(ok)-1] + `,"series":{"count":3}}`,
		ok[:len(ok)-1] + `,"reason":"Stale"}`,
	} {
		var c eventSeriesCache
		c.accept(eventWrite{event: e, prev: prev, count: prev.count + 1}, []byte(data))
		c.accept(eventWrite{event: e, count: 1}, []byte(data))
		if len(c.entries) != 0 {
			t.Fatalf("cached ambiguous response %d", i)
		}
	}
	for _, bad := range []seriesRecord{{name: "other", uid: "event-a", version: "22", count: 1}, {name: "watcher-ok", uid: "event-b", version: "22", count: 1}, {name: "watcher-ok", uid: "event-a", version: "23", count: 1}} {
		var c eventSeriesCache
		c.accept(eventWrite{event: e, prev: bad, count: bad.count + 1}, []byte(ok))
		if len(c.entries) != 0 {
			t.Fatal("cached changed identity or unchanged revision")
		}
	}
}

func TestEventSeriesRecorder(t *testing.T) {
	ctx := t.Context()
	e := sampleSeriesEvent()
	request := 0
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		request++
		patch := request == 2 || request == 3
		if req.Method != map[bool]string{true: "PATCH", false: "POST"}[patch] {
			t.Fatalf("request %d unexpected %s", request, req.Method)
		}
		if patch {
			data, err := io.ReadAll(req.Body)
			var body seriesPatch
			if err != nil || json.Unmarshal(data, &body) != nil || body.Series.Count != int32(request) || body.Metadata.Version != fmt.Sprint(request-1) || body.Series.LastObservedTime.IsZero() {
				t.Fatalf("request %d invalid patch %s", request, data)
			}
			if request == 3 {
				return discoveryReply(409, `{"kind":"Status","status":"Failure","reason":"Conflict"}`), nil
			}
		}
		return discoveryReply(200, fmt.Sprintf(`{"apiVersion":"events.k8s.io/v1","kind":"Event","metadata":{"name":"event-1","namespace":"dev","uid":"a","resourceVersion":"%d"}}`, request)), nil
	}).api
	r := newRecorder(api, &controllerMetrics{name: "watcher"}, nil, 1000, 0)
	for i := 1; i <= 6; i++ {
		e.Regarding.ResourceVersion = fmt.Sprint(i)
		if i >= 5 {
			e.Regarding.UID = ""
		}
		if err := r.writeEvent(ctx, r.series.prepare(e)); (err != nil) != (i == 3) {
			t.Fatalf("request %d error %v", i, err)
		}
		if request != i {
			t.Fatalf("unexpected replay %d", request)
		}
	}
}
