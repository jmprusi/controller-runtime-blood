package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

// Millisecond boundaries from controller-runtime's consistency client.
// Each manager has one fixed set of possible operation/result pairs, even
// when controllers add and retire temporary feeds.
var consistencyBounds = [...]int{5, 10, 25, 50, 100, 250, 500, 1000, 2000, 4000, 6000, 8000, 10000}

type consistencyDuration struct {
	buckets [len(consistencyBounds) + 1]uint64
	seconds float64
}

type consistencyMetrics struct {
	mu      sync.Mutex
	samples [2][3]consistencyDuration
}

// One observation for each sealed read, including immediately satisfied
// barriers. The lookup itself, including a cache miss, is outside the timer.
func (m *consistencyMetrics) wait(ctx context.Context, store *readerStore, key string) error {
	start := time.Now()
	err := store.await(ctx, key)
	m.observe(key == "", time.Since(start), err)
	return err
}

func (m *consistencyMetrics) observe(list bool, elapsed time.Duration, err error) {
	op, result, bucket := 0, 0, 0
	if list {
		op = 1
	}
	if errors.Is(err, context.DeadlineExceeded) {
		result = 1
	} else if err != nil {
		result = 2
	}
	for bucket < len(consistencyBounds) && elapsed > time.Duration(consistencyBounds[bucket])*time.Millisecond {
		bucket++
	}
	m.mu.Lock()
	row := &m.samples[op][result]
	row.buckets[bucket]++
	row.seconds += elapsed.Seconds()
	m.mu.Unlock()
}

func (m *consistencyMetrics) write(w io.Writer, family func(string, string, string)) {
	if m == nil {
		return
	}
	m.mu.Lock()
	snapshot := m.samples
	m.mu.Unlock()
	const metric = "controller_runtime_client_consistency_wait_duration_seconds"
	first := true
	for op, name := range []string{"get", "list"} {
		for result, label := range []string{"success", "timeout", "error"} {
			row := snapshot[op][result]
			if row == (consistencyDuration{}) {
				continue
			}
			if first {
				family(metric, "histogram", "Length of time waiting for the cache to observe writes before serving reads.")
				first = false
			}
			labels := fmt.Sprintf(`operation=%q,result=%q`, name, label)
			var n uint64
			for i, ms := range consistencyBounds {
				n += row.buckets[i]
				fmt.Fprintf(w, "%s_bucket{%s,le=\"%g\"} %d\n", metric, labels, float64(ms)/1000, n)
			}
			n += row.buckets[len(consistencyBounds)]
			fmt.Fprintf(w, "%s_bucket{%s,le=\"+Inf\"} %d\n", metric, labels, n)
			fmt.Fprintf(w, "%s_sum{%s} %g\n", metric, labels, row.seconds)
			fmt.Fprintf(w, "%s_count{%s} %d\n", metric, labels, n)
		}
	}
}
