//go:build resources && (darwin || linux)

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// Prime the secondary indexes with one root before timing a burst. Every
// subsequent root must match four distinct ConfigMaps through five keys.
// All input documents and patch responses are encoded outside the timer.
func managerSubscriptions(t *testing.T, binary string) measurement {
	return managerBurst(t, binary, 1000, false)
}

// After all initial repairs, a single secondary update must wake every
// subscribed Person exactly once. Only the live root reads and repairs
// belong to this timed interval. The seed has no shared key.
func managerFanout(t *testing.T, binary string) measurement {
	return managerBurst(t, binary, 1000, true)
}

func managerBurst(t *testing.T, binary string, n int, fanout bool) measurement {
	t.Helper()
	const (
		people = "/apis/lab.example/v1/namespaces/sample/people"
		field  = prefix + "message"
	)
	encode := func(value any) []byte {
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	key := func(i int) string { return fmt.Sprintf("cfg-%04d", i%n) }
	items := make([]object, n)
	var events bytes.Buffer
	type repair struct {
		version  string
		response []byte
	}
	pending := make(map[string]repair, n+1)
	live := make(map[string][]byte)
	next := make(map[string]repair)
	var seed []byte
	for i := 0; i <= n; i++ {
		name, version := "person-"+strconv.Itoa(i), strconv.Itoa(i+1)
		if i == 0 {
			name = "seed"
		}
		meta := object{"name": name, "uid": "uid-" + name, "namespace": "sample", "resourceVersion": version,
			"labels": object{prefix + "enabled": "true"}}
		root := object{"apiVersion": "lab.example/v1", "kind": "Person", "metadata": meta,
			"spec": object{"names": []string{key(i), key(i + 1)}, "teams": []string{key(i), key(i + 2)}, "zone": key(i + 3)}}
		if i == 0 {
			seed = encode(root)
		} else {
			if fanout {
				root["spec"].(object)["teams"] = []string{key(i), key(i + 2), "shared"}
			}
			items[i-1] = object{"apiVersion": "v1", "kind": "ConfigMap",
				"metadata": object{"name": key(i), "namespace": "sample", "uid": key(i), "resourceVersion": version},
				"data":     object{"team": key(i), "zone": key(i)}}
			events.Write(encode(object{"type": "ADDED", "object": root}))
			events.WriteByte('\n')
		}
		meta["annotations"] = object{field: "4"}
		meta["resourceVersion"] = strconv.Itoa(i + n + 2)
		p := people + "/" + name
		pending[p] = repair{version, encode(root)}
		if fanout && i != 0 {
			live[p] = pending[p].response
			meta["annotations"] = object{field: "5"}
			meta["resourceVersion"] = strconv.Itoa(i + 2*n + 3)
			next[p] = repair{strconv.Itoa(i + n + 2), encode(root)}
		}
	}
	change := encode(object{"type": "ADDED", "object": object{"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": object{"name": "shared", "namespace": "sample", "uid": "shared", "resourceVersion": strconv.Itoa(n + 2)},
		"data":     object{"team": "shared"}}})
	change = append(change, '\n')
	configs := encode(object{"apiVersion": "v1", "kind": "ConfigMapList", "metadata": object{"resourceVersion": strconv.Itoa(n + 1)}, "items": items})
	initial := encode(object{"apiVersion": "lab.example/v1", "kind": "PersonList", "metadata": object{"resourceVersion": "1"}, "items": []json.RawMessage{seed}})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	primed, watching, ready, done := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	updating := false
	var mu sync.Mutex
	var started, finished time.Time
	calls := map[string]int{}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		p := r.URL.Path
		if r.Method == "GET" {
			watch := r.URL.Query().Get("watch") == "true"
			id := p
			if watch {
				id += "?watch"
			}
			mu.Lock()
			calls[id]++
			first := calls[id] == 1
			if body, ok := live[id]; ok && updating && first {
				delete(live, id)
				mu.Unlock()
				w.Write(body)
				return
			}
			mu.Unlock()
			if !first {
				t.Errorf("unexpected repeated GET %s", id)
				w.WriteHeader(400)
				return
			}
			wait := func(ch <-chan struct{}) bool {
				select {
				case <-ch:
					return true
				case <-ctx.Done():
					return false
				case <-r.Context().Done():
					return false
				}
			}
			switch id {
			case "/apis/lab.example/v1":
				fmt.Fprint(w, `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"lab.example/v1","resources":[{"name":"people","kind":"Person","namespaced":true}]}`)
			case "/api/v1":
				fmt.Fprint(w, `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true}]}`)
			case people:
				w.Write(initial)
			case path:
				w.Write(configs)
			case people + "/seed":
				w.Write(seed)
			case path + "?watch":
				w.(http.Flusher).Flush()
				close(watching)
				if fanout && wait(ready) {
					mu.Lock()
					started = time.Now()
					mu.Unlock()
					w.Write(change)
					w.(http.Flusher).Flush()
				}
				wait(nil)
			case people + "?watch":
				w.(http.Flusher).Flush()
				if !wait(primed) || !wait(watching) {
					return
				}
				if !fanout {
					mu.Lock()
					started = time.Now()
					mu.Unlock()
				}
				w.Write(events.Bytes())
				w.(http.Flusher).Flush()
				wait(nil)
			default:
				t.Errorf("unexpected GET %s", id)
				w.WriteHeader(400)
			}
			return
		}
		var patch struct {
			Metadata struct {
				ResourceVersion string
				Annotations     map[string]string
			}
		}
		err := json.NewDecoder(r.Body).Decode(&patch)
		mu.Lock()
		rec, ok := pending[p]
		want := "4"
		if updating {
			want = "5"
			if _, unread := live[p]; unread {
				ok = false
			}
		}
		if !ok || err != nil || r.Method != "PATCH" || patch.Metadata.ResourceVersion != rec.version ||
			len(patch.Metadata.Annotations) != 1 || patch.Metadata.Annotations[field] != want {
			mu.Unlock()
			t.Errorf("unexpected %s %s %+v", r.Method, p, patch)
			w.WriteHeader(400)
			return
		}
		delete(pending, p)
		startFanout := len(pending) == 0 && fanout && !updating
		if startFanout {
			updating = true
			pending = next
		}
		last := len(pending) == 0
		if last {
			finished = time.Now()
		}
		mu.Unlock()
		w.Write(rec.response)
		w.(http.Flusher).Flush()
		if p == people+"/seed" {
			close(primed)
		}
		if startFanout {
			close(ready)
		}
		if last {
			close(done)
		}
	}))
	// A 4-worker controller should reuse its connections throughout the
	// burst. Reopening sockets on every wave can exhaust ephemeral ports.
	var connections atomic.Int64
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "manager", strings.TrimPrefix(server.URL, "http://127.0.0.1:"),
		"--workers=4", "--cache", "--watch", "--share-informers", "--controller=counts,lab.example/v1,Person,sample,message",
		"--watch-count=counts,v1,ConfigMap,data.team,spec.teams,name:spec.names,match:data.zone=spec.zone")
	cmd.Env = []string{"PATH="}
	var logs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &logs, &logs
	begin := time.Now()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	select {
	case err := <-exited:
		t.Fatalf("%s exited before all patches: %v %s", binary, err, logs.String())
	case <-done:
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			cancel()
			<-exited
			t.Fatal(err)
		}
		if err := <-exited; err != nil {
			t.Fatalf("%s shutdown: %v %s", binary, err, logs.String())
		}
	}
	m := processMeasurement(cmd.ProcessState, time.Since(begin))
	mu.Lock()
	defer mu.Unlock()
	want := 7
	if fanout {
		want += n
	}
	if len(calls) != want || len(pending) != 0 || len(live) != 0 || started.IsZero() {
		t.Fatalf("got %d unique GETs, expected %d, missing %d reads and %d repairs", len(calls), want, len(live), len(pending))
	}
	m.stream = float64(finished.Sub(started)) / 1e6
	m.connections = connections.Load()
	if n >= 1000 && m.connections > 32 {
		t.Errorf("%s used %d TCP connections for a %d-root burst with four workers and two watches", binary, m.connections, n)
	}
	return m
}

// TestManagerFanoutScale runs the largest fan-out case once per binary
// for a quick check with connection counts between full comparisons.
func TestManagerFanoutScale(t *testing.T) {
	for _, binary := range []string{"reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			m := managerBurst(t, "../../.build/"+binary, 10000, true)
			t.Logf("10000 roots: burst_ms=%.2f cpu_ms=%.2f peak_MiB=%.2f connections=%d", m.stream, m.cpu, m.rss, m.connections)
		})
	}
}
