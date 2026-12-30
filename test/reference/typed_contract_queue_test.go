//go:build typedqueue

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os/exec"
	"reflect"
	"testing"
	"time"
)

// A key is the complete tuple. Group/path joins would alias the first
// two records, and a floating-point JSON bridge would alias the last two.
type streamKey struct {
	Group string `json:"group"`
	Path  string `json:"path"`
	Shard uint64 `json:"shard"`
}
type dispatchAction struct {
	Op       string    `json:"op"`
	Key      streamKey `json:"key"`
	Priority int32     `json:"priority"`
	Now      int64     `json:"now"`
	Delay    int       `json:"delay"`
	Receipt  int       `json:"receipt"`
}
type dispatchState struct {
	OK       bool       `json:"ok"`
	Taken    *streamKey `json:"taken"`
	Pending  int        `json:"pending"`
	Running  int        `json:"running"`
	Deadline int64      `json:"deadline"`
	Requeues int        `json:"requeues"`
}

func queueHistory(t *testing.T, seed uint64) ([]dispatchAction, []dispatchState) {
	t.Helper()
	keys := []streamKey{{"a/b", "c", 1}, {"a", "b/c", 1}, {}, {"α/β", "🌱", 2}, {"a", "", 0}, {"", "a", 0},
		{"a\nb", "x\u0000y", 10}, {"team", "api", 1 << 53}, {"team", "api", 1<<53 + 1}}
	q := NewTypedQueueWithPolicy[streamKey](RunOptions{RetryBase: 10 * time.Millisecond, RetryMax: 50 * time.Millisecond, MaxAttempts: 2})
	var receipts []TypedItem[streamKey]
	var active []int
	var actions []dispatchAction
	var states []dispatchState
	replayRejected, exhausted := 0, 0
	now := int64(time.Second)
	do := func(step dispatchAction) {
		// Keep all deadlines distinct while varying the order of expirations.
		now += 1_000_003
		step.Now = now
		at := time.Unix(0, now)
		s := dispatchState{OK: true}
		switch step.Op {
		case "add":
			q.AddPriority(step.Key, step.Priority)
		case "take":
			item, ok := q.Take(at)
			s.OK = ok
			if ok {
				s.Taken = &item.Key
				active = append(active, len(receipts))
				receipts = append(receipts, item)
			}
		case "replay", "tamper":
			item := receipts[step.Receipt]
			if step.Op == "tamper" {
				item.Key = step.Key
			}
			if q.Finish(item) {
				t.Fatalf("invalid receipt accepted: %+v", step)
			}
			s.OK = false
			replayRejected++
		default:
			item := receipts[step.Receipt]
			step.Key = item.Key
			switch step.Op {
			case "done":
				s.OK = q.Finish(item)
			case "after":
				s.OK = q.FinishAfter(item, at, time.Duration(step.Delay)*time.Millisecond)
			case "poll":
				s.OK = q.Poll(item, at)
			case "retry":
				s.OK = q.Retry(item, at, time.Duration(step.Delay)*time.Millisecond)
				if !s.OK {
					exhausted++
				}
			default:
				t.Fatalf("bad step: %v", step)
			}
			if !s.OK && step.Op != "retry" {
				t.Fatalf("valid receipt rejected: %v", step)
			}
		}
		s.Pending, s.Running = q.Pending(), q.Running()
		if d, ok := q.NextDeadline(); ok {
			s.Deadline = d.UnixNano()
		}
		s.Requeues = q.NumRequeues(step.Key)
		if s.Pending > len(keys) || s.Running != len(active) {
			t.Fatalf("queue bookkeeping: %+v", s)
		}
		actions = append(actions, step)
		states = append(states, s)
	}
	rng := rand.New(rand.NewPCG(seed, 0xacca))
	for _, k := range keys {
		do(dispatchAction{Op: "add", Key: k})
	}
	var old []int
	finish := func(slot int, op string, delay int) {
		receipt := active[slot]
		active[slot] = active[len(active)-1]
		active = active[:len(active)-1]
		old = append(old, receipt)
		do(dispatchAction{Op: op, Receipt: receipt, Delay: delay})
	}
	for i := 0; i < 4096; i++ {
		k := keys[rng.IntN(len(keys))]
		switch n := rng.IntN(100); {
		case n < 5 && len(old) > 0:
			do(dispatchAction{Op: "replay", Receipt: old[rng.IntN(len(old))]})
		case n < 10 && len(active) > 0:
			k.Group = "never-queued"
			do(dispatchAction{Op: "tamper", Receipt: active[rng.IntN(len(active))], Key: k})
		case n < 39:
			do(dispatchAction{Op: "add", Key: k, Priority: int32(rng.IntN(7) - 3)})
		case n < 69 || len(active) == 0:
			do(dispatchAction{Op: "take", Key: k})
		default:
			outcomes := []string{"done", "done", "poll", "after", "retry", "retry", "retry"}
			finish(rng.IntN(len(active)), outcomes[rng.IntN(len(outcomes))], rng.IntN(24))
		}
	}
	for q.Pending() > 0 {
		if len(actions) > 4300 {
			t.Fatal("did not drain")
		}
		if len(active) > 0 {
			finish(0, "done", 0)
			continue
		}
		now += int64(time.Second)
		do(dispatchAction{Op: "take"})
	}
	if replayRejected < 100 || exhausted < 10 || len(receipts) < 300 {
		t.Fatalf("insufficient coverage %d/%d/%d", replayRejected, exhausted, len(receipts))
	}
	return actions, states
}

func TestTypedQueueLibrary(t *testing.T) {
	for _, seed := range []uint64{1, 37, 987654321} {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			actions, want := queueHistory(t, seed)
			encoded, err := json.Marshal(actions)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--typed-queue")
			cmd.Env = []string{"PATH="}
			cmd.Stdin = bytes.NewReader(encoded)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("queue consumer: %v %s", err, out)
			}
			var got []dispatchState
			if err := json.Unmarshal(out, &got); err != nil {
				t.Fatal(err)
			}
			if len(got) != len(want) {
				t.Fatalf("wrong length %d, want %d", len(got), len(want))
			}
			for i := range got {
				if !reflect.DeepEqual(got[i], want[i]) {
					t.Fatalf("step %d %+v: blood %+v %v, go %+v %v", i, actions[i], got[i], got[i].Taken, want[i], want[i].Taken)
				}
			}
			t.Logf("matched %d operations including final drain", len(actions))
		})
	}
}
