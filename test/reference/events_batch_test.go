package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"
)

type batchDelivery struct {
	method, name string
	seriesPatch
}

func batchRecorder(t *testing.T, writes *[]batchDelivery) *eventRecorder {
	t.Helper()
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		d := batchDelivery{method: req.Method, name: "series"}
		if req.Method == http.MethodPatch {
			d.name = req.URL.Path[strings.LastIndex(req.URL.Path, "/")+1:]
			if err := json.NewDecoder(req.Body).Decode(&d.seriesPatch); err != nil {
				t.Fatal(err)
			}
		}
		*writes = append(*writes, d)
		return discoveryReply(200, fmt.Sprintf(`{"apiVersion":"events.k8s.io/v1","kind":"Event","metadata":{"name":"%s","namespace":"dev","uid":"a","resourceVersion":"rv%d"}}`, d.name, len(*writes))), nil
	}).api
	return newRecorder(api, &controllerMetrics{name: "watcher"}, nil, 1000, 100)
}

func TestEventBatchWatermarksAndFixedDeadline(t *testing.T) {
	var writes []batchDelivery
	r := batchRecorder(t, &writes)
	start := time.Unix(100, 123456000)
	e := sampleSeriesEvent()
	stage := func(dequeued, observed time.Duration) {
		e.EventTime.Time = start.Add(observed)
		r.stageEvent(t.Context(), e, start.Add(dequeued))
	}
	stage(0, 0)
	stage(time.Millisecond, -time.Millisecond)
	if len(writes) != 2 || writes[0].method != "POST" || writes[1].Series.Count != 2 || !writes[1].Series.LastObservedTime.Time.Equal(start) {
		t.Fatalf("first deliveries %+v", writes)
	}
	stage(2*time.Millisecond, 2*time.Millisecond)
	stage(60*time.Millisecond, 50*time.Millisecond)
	stage(99*time.Millisecond, 20*time.Millisecond)
	if len(writes) != 2 || len(r.series.queue) != 1 || !r.series.queue[0].due.Equal(start.Add(102*time.Millisecond)) {
		t.Fatal("deadline shifted")
	}
	stage(102*time.Millisecond, 102*time.Millisecond)
	if len(writes) != 3 || writes[2].Series.Count != 5 || writes[2].Metadata.Version != "rv2" || !writes[2].Series.LastObservedTime.Time.Equal(start.Add(50*time.Millisecond)) {
		t.Fatalf("expected latest time, got %+v", writes)
	}
	if len(r.series.queue) != 1 || r.series.queue[0].write.prev.version != "rv3" {
		t.Fatal("did not chain a new batch from the acknowledged RV")
	}
	stage(103*time.Millisecond, 2*time.Second)
	if len(writes) != 5 || writes[3].Series.Count != 6 || writes[4].method != "POST" {
		t.Fatalf("incorrect idle boundary %+v", writes)
	}
}

func TestEventBatchBoundedAndOverflow(t *testing.T) {
	var writes []batchDelivery
	r := batchRecorder(t, &writes)
	e := sampleSeriesEvent()
	now := e.EventTime.Time
	for i := 0; i < maxEventSeries+10; i++ {
		e.Note = fmt.Sprintf("event-%d", i)
		r.series.put(seriesKey(e), seriesRecord{name: e.Note, uid: "a", version: "seed", count: 2, observed: now})
		if i <= maxEventBatches {
			r.stageEvent(t.Context(), e, now)
		}
	}
	if len(writes) != 1 || writes[0].name != "event-0" || writes[0].Series.Count != 3 || len(r.series.queue) != maxEventBatches || len(r.series.pending)+len(r.series.entries) != maxEventSeries {
		t.Fatal("pending pressure lost records or exceeded capacity")
	}
	e.Note = "event-1"
	r.series.pending[seriesKey(e)].write.count = math.MaxInt32
	r.stageEvent(t.Context(), e, now)
	if len(writes) != 3 || writes[1].Series.Count != math.MaxInt32 || writes[2].method != "POST" {
		t.Fatalf("overflow deliveries %+v", writes)
	}
}

func TestEventBatchDrainAndCancel(t *testing.T) {
	for _, clean := range []bool{false, true} {
		var writes []batchDelivery
		r := batchRecorder(t, &writes)
		e := sampleSeriesEvent()
		for range 7 {
			r.pending <- e
		}
		close(r.pending)
		ctx, cancel := context.WithCancel(t.Context())
		if !clean {
			cancel()
		}
		r.send(ctx)
		cancel()
		if clean {
			if len(writes) != 3 || writes[2].Series.Count != 7 || r.metrics.sent.Load() != 3 {
				t.Fatalf("drain writes %+v", writes)
			}
		} else if len(writes) != 0 {
			t.Fatal("canceled sender wrote to server")
		}
	}
}
