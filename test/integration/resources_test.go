//go:build resources && (darwin || linux)

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

type workload struct {
	name         string
	count, drift int
	cache, watch bool
}

type measurement struct {
	wall, cpu, rss, stream float64
	connections            int64
}

// Inputs and responses are serialized before timing. Each fresh process
// must make exactly the expected reads and version-checked repairs.
func (w workload) run(t *testing.T, binary string) measurement {
	t.Helper()
	const field = prefix + "message"
	type record struct {
		before, after        []byte
		version, value       string
		read, written, stale bool
	}
	objects := make(map[string]*record)
	list := make([]json.RawMessage, 0, w.count)
	var events bytes.Buffer
	marshal := func(v any) []byte {
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	for i := range w.count {
		name := fmt.Sprintf("cm-%04d", i)
		version := strconv.Itoa(i + 2)
		value := "desired-" + name
		ann := object{field: value, "other": "keep"}
		stale := i*w.drift/w.count != (i+1)*w.drift/w.count
		if stale {
			ann[field] = "stale"
		}
		meta := object{"name": name, "namespace": "sample", "resourceVersion": version,
			"labels": object{prefix + "enabled": "true"}, "annotations": ann}
		cm := object{"kind": "ConfigMap", "apiVersion": "v1", "metadata": meta, "data": object{"message": value}}
		before := marshal(cm)
		if w.watch {
			events.Write(marshal(object{"type": "ADDED", "object": cm}))
			events.WriteByte('\n')
		} else {
			list = append(list, before)
		}
		ann[field] = value
		meta["resourceVersion"] = strconv.Itoa(w.count + 2 + i)
		objects[path+"/"+name] = &record{before: before, after: marshal(cm), version: version, value: value, stale: stale}
	}
	initial := marshal(object{"apiVersion": "v1", "kind": "ConfigMapList", "metadata": object{"resourceVersion": "1"}, "items": list})
	var mu sync.Mutex
	var started, finished time.Time
	lists, watches, writes := 0, 0, 0
	done := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", "application/json")
		if r.URL.Path == path && r.Method == "GET" {
			if r.URL.Query().Get("watch") != "true" {
				mu.Lock()
				lists++
				mu.Unlock()
				rw.Write(initial)
				return
			}
			mu.Lock()
			watches++
			n := watches
			mu.Unlock()
			// EOF drains all in-flight work. End the reconnect outside
			// the timed interval, after checking the resumed version.
			if w.watch && n == 2 && r.URL.Query().Get("resourceVersion") == strconv.Itoa(w.count+1) {
				rw.WriteHeader(403)
				return
			}
			if !w.watch || n != 1 {
				t.Error("unexpected watch")
				rw.WriteHeader(403)
				return
			}
			rw.(http.Flusher).Flush()
			mu.Lock()
			started = time.Now()
			mu.Unlock()
			rw.Write(events.Bytes())
			rw.(http.Flusher).Flush()
			select {
			case <-done:
			case <-r.Context().Done():
				return
			}
			return
		}
		rec := objects[r.URL.Path]
		if rec == nil {
			t.Errorf("unknown key %q", r.URL.Path)
			rw.WriteHeader(400)
			return
		}
		if r.Method == "GET" {
			mu.Lock()
			if w.cache || rec.read {
				t.Errorf("unexpected read %s", r.URL.Path)
			}
			rec.read = true
			mu.Unlock()
			rw.Write(rec.before)
			return
		}
		var patch struct {
			Metadata struct {
				ResourceVersion string
				Annotations     map[string]string
			}
		}
		if r.Method != "PATCH" || json.NewDecoder(r.Body).Decode(&patch) != nil || patch.Metadata.ResourceVersion != rec.version ||
			len(patch.Metadata.Annotations) != 1 || patch.Metadata.Annotations[field] != rec.value {
			t.Errorf("wrong request for %s", r.URL.Path)
			rw.WriteHeader(400)
			return
		}
		mu.Lock()
		if !rec.stale || rec.written || (!w.cache && !rec.read) {
			t.Errorf("unexpected repair %s", r.URL.Path)
		}
		rec.written = true
		writes++
		if writes == w.drift {
			finished = time.Now()
			close(done)
		}
		mu.Unlock()
		rw.Write(rec.after)
	}))
	args := []string{strings.TrimPrefix(server.URL, "http://127.0.0.1:"), "sample", "--workers=4"}
	if w.cache {
		args = append(args, "--cache")
	}
	if w.watch {
		args = append(args, "--watch")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Env = append(os.Environ(), "PATH=")
	begin := time.Now()
	out, err := cmd.CombinedOutput()
	elapsed := time.Since(begin)
	server.Close()
	if ctx.Err() != nil || cmd.ProcessState == nil || !cmd.ProcessState.Exited() || (err != nil) != w.watch {
		t.Fatalf("%s %s: %v %s", binary, w.name, err, out)
	}
	expectedWatches := 0
	if w.watch {
		expectedWatches = 2
	}
	if lists != 1 || watches != expectedWatches || writes != w.drift {
		t.Fatalf("got %d lists, %d watches and %d writes", lists, watches, writes)
	}
	for name, r := range objects {
		if r.read == w.cache || r.stale != r.written {
			t.Fatalf("missing or extra work on %s", name)
		}
	}
	m := processMeasurement(cmd.ProcessState, elapsed)
	if w.watch {
		m.stream = float64(finished.Sub(started)) / 1e6
	}
	return m
}

func processMeasurement(state *os.ProcessState, elapsed time.Duration) measurement {
	rss := float64(state.SysUsage().(*syscall.Rusage).Maxrss)
	if runtime.GOOS == "linux" {
		rss *= 1024
	}
	return measurement{wall: float64(elapsed) / 1e6, cpu: float64(state.UserTime()+state.SystemTime()) / 1e6, rss: rss / (1 << 20)}
}

// Emit each process measurement after timing the whole workload. Keep
// values together so a reader can recompute medians and inspect outliers.
func logProcessSamples(t *testing.T, workload, binary string, runs []measurement) {
	t.Helper()
	for i, m := range runs {
		t.Logf("sample workload=%q binary=%q trial=%d wall_ms=%g watch_ms=%g cpu_ms=%g peak_MiB=%g",
			workload, binary, i+1, m.wall, m.stream, m.cpu, m.rss)
	}
}

func TestResources(t *testing.T) {
	const trials = 11
	binaries := []string{"../../.build/reference", controllerLabPath}
	for _, binary := range binaries {
		info, err := os.Stat(binary)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%s %d bytes", binary, info.Size())
	}
	compare := func(name string, run func(*testing.T, string) measurement) {
		t.Run(name, func(t *testing.T) {
			var results [2][]measurement
			for i := -1; i < trials; i++ {
				for j := range binaries {
					k := (i + 1 + j) % 2
					m := run(t, binaries[k])
					if i >= 0 {
						results[k] = append(results[k], m)
					}
				}
			}
			for i, runs := range results {
				logProcessSamples(t, name, binaries[i], runs)
				var wall, cpu, rss, stream []float64
				for _, m := range runs {
					wall = append(wall, m.wall)
					cpu = append(cpu, m.cpu)
					rss = append(rss, m.rss)
					stream = append(stream, m.stream)
				}
				for _, values := range [][]float64{wall, cpu, rss, stream} {
					slices.Sort(values)
				}
				mid := trials / 2
				t.Logf("%s n=%d wall_ms=%.2f [p10=%.2f p90=%.2f] cpu_ms=%.2f peak_MiB=%.2f watch_ms=%.2f", binaries[i], trials, wall[mid], wall[1], wall[trials-2], cpu[mid], rss[mid], stream[mid])
			}
		})
	}
	for _, w := range []workload{
		{"empty", 0, 0, false, false},
		{"live-100", 100, 10, false, false},
		{"cache-100", 100, 10, true, false},
		{"cache-100-all-stale", 100, 100, true, false},
		{"live-1000", 1000, 100, false, false},
		{"cache-10000-converged", 10000, 0, true, false},
		{"watch-100", 100, 100, true, true},
		{"watch-1000", 1000, 1000, true, true},
	} {
		compare(w.name, w.run)
	}
	compare("manager-1000", managerSubscriptions)
	compare("fanout-1000", managerFanout)
	compare("fanout-10000", func(t *testing.T, binary string) measurement {
		return managerBurst(t, binary, 10000, true)
	})
	compare("operator-100", operatorProvision)
}
