//go:build parity

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	coordination "k8s.io/api/coordination/v1"
)

const leaseRoot = "/apis/coordination.k8s.io/v1/namespaces/locks/leases"

// Two API addresses identify the caller without relying on headers or on
// which language it uses. Both addresses share one optimistic Lease store.
type leaseFixture struct {
	mu            sync.Mutex
	lease         *coordination.Lease
	version       int
	committed     time.Time
	createStarted chan struct{}
	created       chan struct{}
	observed      chan struct{}
	watching      chan string
	writes        []string
	stallRenewal  bool
	activeWatch   string
}

func (f *leaseFixture) api(t *testing.T, id string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1" {
			fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true}]}`)
			return
		}
		if r.URL.Path == leaseRoot && r.Method == "POST" {
			// Force the two candidates to race at the same missing version.
			// Make "first" win, independent of OS scheduling.
			if id == "second" {
				select {
				case <-f.createStarted:
					t.Error("standby retried create without a fresh read")
					w.WriteHeader(400)
					return
				default:
					close(f.createStarted)
				}
				select {
				case <-f.created:
				case <-r.Context().Done():
					return
				}
			} else {
				select {
				case <-f.createStarted:
				case <-r.Context().Done():
					return
				}
			}
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if r.URL.Path == leaseRoot+"/mirror" && r.Method == "GET" {
			if f.lease == nil {
				w.WriteHeader(404)
				return
			}
			if id == "second" && f.version >= 2 && *f.lease.Spec.HolderIdentity == "first" {
				select {
				case <-f.observed:
				default:
					close(f.observed)
				}
			}
			json.NewEncoder(w).Encode(f.lease)
			return
		}
		create := r.URL.Path == leaseRoot && r.Method == "POST"
		if create || (r.URL.Path == leaseRoot+"/mirror" && r.Method == "PATCH") {
			var next coordination.Lease
			if err := json.NewDecoder(r.Body).Decode(&next); err != nil {
				t.Errorf("invalid Lease from %s: %v", id, err)
				w.WriteHeader(400)
				return
			}
			if create && f.lease != nil || !create && (f.lease == nil || next.ResourceVersion != f.lease.ResourceVersion) {
				w.WriteHeader(409)
				return
			}
			// Leave the leader's next renewal unanswered. The other API
			// address remains available to the standby throughout the outage.
			if f.stallRenewal && id == "first" && f.version >= 2 {
				f.mu.Unlock()
				<-r.Context().Done()
				f.mu.Lock()
				return
			}
			spec := next.Spec
			if spec.HolderIdentity == nil || *spec.HolderIdentity != id || spec.LeaseDurationSeconds == nil || *spec.LeaseDurationSeconds != 3 ||
				spec.LeaseTransitions == nil || spec.AcquireTime == nil || spec.RenewTime == nil {
				t.Errorf("invalid Lease spec from %s: %+v", id, spec)
				w.WriteHeader(400)
				return
			}
			if f.lease != nil && *f.lease.Spec.HolderIdentity != id {
				if f.activeWatch != "" {
					t.Errorf("previous leader %s still watching at takeover", f.activeWatch)
				}
				if elapsed := time.Since(f.committed); elapsed < 3*time.Second {
					t.Errorf("premature takeover by %s after %v", id, elapsed)
				}
				if *spec.LeaseTransitions != 1 {
					t.Errorf("wrong transition count %d", *spec.LeaseTransitions)
				}
			}
			f.version++
			next.APIVersion, next.Kind = "coordination.k8s.io/v1", "Lease"
			next.Name, next.Namespace, next.ResourceVersion = "mirror", "locks", strconv.Itoa(f.version)
			f.lease, f.committed = &next, time.Now()
			if create {
				close(f.created)
				w.WriteHeader(201)
			}
			json.NewEncoder(w).Encode(f.lease)
			return
		}
		if f.lease == nil || *f.lease.Spec.HolderIdentity != id {
			t.Errorf("nonleader %s issued %s %s", id, r.Method, r.URL)
			w.WriteHeader(403)
			return
		}
		switch {
		case r.URL.Path == path && r.Method == "GET" && r.URL.Query().Get("watch") == "true":
			w.(http.Flusher).Flush()
			f.activeWatch = id
			f.watching <- id
			f.mu.Unlock()
			<-r.Context().Done()
			f.mu.Lock()
			f.activeWatch = ""
		case r.URL.Path == path && r.Method == "GET":
			fmt.Fprintf(w, `{"apiVersion":"v1","kind":"ConfigMapList","metadata":{"resourceVersion":"20"},"items":[{"kind":"ConfigMap","apiVersion":"v1","metadata":{"namespace":"sample","name":"demo","resourceVersion":"19","labels":{"mirror.blood.dev/enabled":"true"}},"data":{"message":"%s"}}]}`, id)
		case r.URL.Path == path+"/demo" && r.Method == "PATCH":
			var patch struct {
				Metadata struct{ Annotations map[string]string }
			}
			if err := json.NewDecoder(r.Body).Decode(&patch); err != nil || patch.Metadata.Annotations[prefix+"message"] != id {
				t.Errorf("invalid repair from %s: %v, %v", id, patch, err)
			}
			f.writes = append(f.writes, id)
			fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Success"}`)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL)
			w.WriteHeader(400)
		}
	}))
}

func TestManagerElectionHandoff(t *testing.T) {
	for _, pair := range []struct {
		first, second string
		stall         bool
	}{
		{"reference", "reference", false}, {"reference", controllerLab, false},
		{controllerLab, "reference", false}, {controllerLab, controllerLab, false},
		{"reference", controllerLab, true}, {controllerLab, "reference", true},
	} {
		name := pair.first + "-" + pair.second
		if pair.stall {
			name += "-stalled"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := &leaseFixture{createStarted: make(chan struct{}), created: make(chan struct{}), observed: make(chan struct{}), watching: make(chan string, 4), stallRenewal: pair.stall}
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			start := func(binary, id string) func() {
				server := f.api(t, id)
				t.Cleanup(server.Close)
				cmd := exec.CommandContext(ctx, "../../.build/"+binary, "manager", strings.TrimPrefix(server.URL, "http://127.0.0.1:"),
					"--watch", "--cache", "--controller=messages,v1,ConfigMap,sample,message",
					"--leader-elect", "--leader-election-namespace=locks", "--leader-election-id=mirror", "--leader-election-identity="+id,
					"--lease-duration=3", "--renew-deadline=2", "--retry-period=1")
				cmd.Env = []string{"PATH="}
				var log bytes.Buffer
				cmd.Stdout, cmd.Stderr = &log, &log
				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}
				done := make(chan struct{})
				expectLoss := id == "first" && pair.stall
				go func() {
					defer close(done)
					err := cmd.Wait()
					if (err != nil) != expectLoss || !cmd.ProcessState.Exited() || (expectLoss && !strings.Contains(log.String(), "renewal deadline")) {
						t.Errorf("%s %s: %v %s", binary, id, err, log.String())
						cancel()
					}
				}()
				t.Cleanup(func() { <-done })
				return func() {
					if !expectLoss {
						if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
							t.Fatal(err)
						}
					}
					<-done
				}
			}
			waitWatch := func(id string) {
				t.Helper()
				select {
				case got := <-f.watching:
					if got != id {
						t.Fatalf("watch from %s, expected %s", got, id)
					}
				case <-ctx.Done():
					t.Fatalf("waiting for %s watch: %v", id, ctx.Err())
				}
			}
			stopFirst := start(pair.first, "first")
			stopSecond := start(pair.second, "second")
			waitWatch("first")
			select {
			case <-f.observed:
			case <-ctx.Done():
				t.Fatal("standby did not observe renewal")
			}
			stopFirst()
			waitWatch("second")
			stopSecond()
			f.mu.Lock()
			defer f.mu.Unlock()
			if strings.Join(f.writes, ",") != "first,second" {
				t.Fatalf("wrong sequence of leader repairs: %v", f.writes)
			}
		})
	}
}
