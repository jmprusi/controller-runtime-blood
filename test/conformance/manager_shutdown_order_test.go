package conformance

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// Hold a distinct API read at each shutdown stage. This makes the order
// observable even when cancellation and joining normally finish in one tick.
func TestManagerShutdownOrder(t *testing.T) {
	binary := clientBinary(t)
	config, cert, tlsKey := webhookCert(t)
	const (
		manager  = devController + sharedFlags
		grace    = " --graceful-shutdown-timeout-ms="
		onStop   = " --monitor-on-stop="
		all      = onStop + "flush,all,v1,ConfigMap,dev,flushed"
		leader   = onStop + "commit,leader,apps/v1,Deployment,dev,committed"
		hooks    = leader + all // declaration order must not decide stop order
		election = electionArgs + " --cache --share-informers --leader-election-release-on-cancel"
		group    = "/apis/lab.example/v1"
		core     = "/api/v1"
		apps     = "/apis/apps/v1"
	)
	start := func(t *testing.T, args string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", args, true)
		a.discover(group, groupDiscovery, people)
		return a
	}
	cohost := func(t *testing.T, args string) (*reconcileAPI, webhook, string, string) {
		t.Helper()
		l := loopback(t)
		w := webhook{address: l.Addr().String(), config: config}
		l.Close()
		opts := args + " --webhook-bind-address=" + w.address + " " + cert + " " + tlsKey
		a, probe, metrics := observedManager(t, binary, opts, false)
		a.discover(group, groupDiscovery, people)
		return a, w, probe, metrics
	}
	stop := func(a *reconcileAPI, sig syscall.Signal) time.Time {
		a.t.Helper()
		now := time.Now()
		if err := a.cmd.Process.Signal(sig); err != nil {
			a.t.Fatal(err)
		}
		return now
	}
	allRead := func(a *reconcileAPI) request {
		a.t.Helper()
		a.discover(core, coreDiscovery, people)
		return a.expect("GET", configsPath+"/flushed", nil)
	}
	leaderRead := func(a *reconcileAPI) request {
		a.t.Helper()
		a.discover(apps, appsDiscovery, people)
		return a.expect("GET", deploymentPath+"/committed", nil)
	}
	// The outstanding GET is a barrier. Until its reply there must be
	// neither another stage's discovery nor a disconnect of later work.
	held := func(a *reconcileAPI, requests ...request) {
		a.t.Helper()
		select {
		case r := <-a.requests:
			a.t.Fatalf("unexpected request during shutdown barrier: %s %s", r.Method, r.URL)
		case <-a.exited:
			a.t.Fatalf("manager stopped during shutdown barrier: %s", a.output)
		case <-time.After(100 * time.Millisecond):
		}
		for _, r := range requests {
			if r.Context().Err() != nil {
				a.t.Fatalf("premature cancellation of %s %s", r.Method, r.URL)
			}
		}
	}
	replyDiscovery := func(r request, resources string) {
		io.WriteString(r.ResponseWriter, resources)
		close(r.done)
	}
	t.Run("all-leader-cache", func(t *testing.T) {
		t.Parallel()
		const ordinary = " --monitor-object=task,all,v1,ConfigMap,dev,active,0 --monitor-object=owned,leader,apps/v1,Deployment,dev,busy,0"
		a := start(t, manager+ordinary+hooks+grace+"5000")
		initial := pendingManagerGets(a, core, apps, people)
		initial[people].ok(personList("1"))
		stream := a.watch("1")
		replyDiscovery(initial[core], coreDiscovery)
		replyDiscovery(initial[apps], appsDiscovery)
		live := pendingManagerGets(a, configsPath+"/active", deploymentPath+"/busy")
		task, owned := live[configsPath+"/active"], live[deploymentPath+"/busy"]
		stream.sendEvent("ADDED", repairTarget("dev"))
		worker := a.patch("kai", "2", object{key: privateMessage})
		stop(a, syscall.SIGINT)
		first := allRead(a)
		disconnected(t, task)
		held(a, first, owned, worker, stream)
		first.ok(indexedConfig("flushed", "3"))
		second := leaderRead(a)
		disconnected(t, owned)
		disconnected(t, worker)
		held(a, second, stream)
		second.ok(indexedDeployment("committed", "4", "config"))
		disconnected(t, stream)
		a.finish(false)
	})
	t.Run("private-stream", func(t *testing.T) {
		t.Parallel()
		// With no shared producer, the controller owns both its watch
		// and live GET. Both must close while the leader hook is held.
		a := start(t, devController+" --watch"+hooks+grace+"5000")
		stream := a.leaderWatch()
		stream.sendEvent("ADDED", ownerRoot("active"))
		worker := a.get("active")
		stop(a, syscall.SIGTERM)
		first := allRead(a)
		held(a, first, stream, worker)
		first.ok(indexedConfig("flushed", "1"))
		second := leaderRead(a)
		disconnected(t, worker)
		disconnected(t, stream)
		held(a, second)
		second.ok(indexedDeployment("committed", "2", "config"))
		a.finish(false)
	})
	t.Run("mixed-controllers-one-stream", func(t *testing.T) {
		t.Parallel()
		const modes = " --controller-election=dev-sync,all --controller-election=owners,leader"
		a := start(t, election+" "+ownerController+modes+hooks+grace+"5000")
		a.discover(group, groupDiscovery, people)
		acquire, page := warmupInitial(a, url.Values{"labelSelector": {label + "=true"}})
		page.ok(personList("1"))
		stream := a.watch("1")
		row := repairTarget("dev")
		row["spec"].(object)["owner"] = "team"
		stream.sendEvent("ADDED", row)
		// Hold both writes on the same row. The second controller joins
		// this already-running feed only once the Lease is acquired.
		early := a.patch("kai", "2", object{key: privateMessage})
		acquire.reject(404)
		create, mine := a.leaseWrite("", "v1", 15, 0, "")
		create.reply(exchange{status: 201, response: mine})
		late := a.patch("kai", "2", object{ownerKey: "team"})
		stop(a, syscall.SIGTERM)
		first := allRead(a)
		disconnected(t, early)
		held(a, first, late, stream)
		first.ok(indexedConfig("flushed", "3"))
		second := leaderRead(a)
		disconnected(t, late)
		held(a, second, stream)
		second.ok(indexedDeployment("committed", "4", "config"))
		read := a.leaseGet()
		disconnected(t, stream)
		read.ok(mine)
		release, ack := expectLeaseRelease(a, "v1", 0)
		release.ok(ack)
		a.finish(false)
	})
	t.Run("parallel-hooks-and-handle-stop", func(t *testing.T) {
		t.Parallel()
		const peer = onStop + "peer,all,lab.example/v1,Person,dev,peer"
		a := start(t, manager+hooks+peer+grace+"5000 --stop-after-ms=900")
		stream := a.leaderWatch()
		init := pendingManagerGets(a, group, core)
		replyDiscovery(init[group], groupDiscovery)
		replyDiscovery(init[core], coreDiscovery)
		calls := pendingManagerGets(a, people+"/peer", configsPath+"/flushed")
		calls[configsPath+"/flushed"].ok(indexedConfig("flushed", "1"))
		held(a, calls[people+"/peer"], stream)
		calls[people+"/peer"].ok(ownerRoot("peer"))
		leaderRead(a).ok(indexedDeployment("committed", "2", "config"))
		a.finish(false)
		disconnected(t, stream)
	})
	t.Run("cluster-key", func(t *testing.T) {
		a := start(t, manager+grace+"5000"+onStop+"check,leader,v1,Namespace,-,dev")
		stream := a.leaderWatch()
		stop(a, syscall.SIGTERM)
		a.discover(core, coreDiscovery, people)
		a.expect("GET", namespaces+"/dev", nil).ok(object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": "dev", "uid": "ns-dev", "resourceVersion": "1"}})
		a.finish(false)
		disconnected(t, stream)
	})

	drainedWorkerGauges := func(t *testing.T, queue string) {
		t.Parallel()
		a, w, _, metrics := cohost(t, manager+grace+"5000"+queue)
		stream := a.leaderWatch()
		stream.sendEvent("ADDED", repairTarget("dev"))
		worker := a.patch("kai", "2", object{key: privateMessage})
		stream.sendEvent("ADDED", personObject("waiting", "3", object{"message": "pending"}, nil))
		queueMetrics(t, metrics, map[string]queueProgress{"dev-sync": {adds: 2, taken: 1}})
		_, finishReview := w.pendingReview(t)
		stop(a, syscall.SIGTERM)
		disconnected(t, worker)
		disconnected(t, stream)
		checkDrainMetrics(t, metrics, 1, 0)

		// Once the cache closes, joined workers and discarded pending
		// work must not appear as activity during the HTTP drain.
		scrape := readRuntimeMetrics(metrics)
		if scrape.err != nil {
			t.Fatal(scrape.err)
		}
		parser := expfmt.NewTextParser(model.LegacyValidation)
		families, err := parser.TextToMetricFamilies(bytes.NewReader(scrape.body))
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{
			"mirror_active_workers", "controller_runtime_active_workers", "workqueue_depth",
			"workqueue_unfinished_work_seconds", "workqueue_longest_running_processor_seconds",
		} {
			samples := families[name].GetMetric()
			if len(samples) != 1 || samples[0].GetGauge() == nil || samples[0].GetGauge().GetValue() != 0 {
				t.Errorf("expected zero %s after controller join, got %v", name, samples)
			}
		}
		// Retiring this queue cannot manufacture a second dispatch or
		// erase observations already made before the stop.
		adds := families["workqueue_adds_total"].GetMetric()
		if len(adds) != 1 || adds[0].GetCounter().GetValue() != 2 {
			t.Errorf("expected both enqueues to remain visible, got %v", adds)
		}
		waited := families["workqueue_queue_duration_seconds"].GetMetric()
		if len(waited) != 1 || waited[0].GetHistogram().GetSampleCount() != 1 {
			t.Errorf("expected one queue wait after shutdown, got %v", waited)
		}
		finishReview()
		a.finish(false)
	}
	t.Run("drained-worker-gauges", func(t *testing.T) {
		drainedWorkerGauges(t, "")
	})
	t.Run("drained-worker-gauges-custom", func(t *testing.T) {
		drainedWorkerGauges(t, " --queue-driver=dev-sync,bounded-fifo,2")
	})
	t.Run("leader-task-fails-during-all-hook", func(t *testing.T) {
		t.Parallel()
		const monitor = " --monitor-object=owned,leader,apps/v1,Deployment,dev,busy,0"
		a := start(t, election+monitor+hooks+grace+"7000")
		a.leaseGet().reject(404)
		create, mine := a.leaseWrite("", "v1", 15, 0, "")
		create.reply(exchange{status: 201, response: mine})
		initial := pendingManagerGets(a, apps, people)
		initial[people].ok(personList("1"))
		stream := a.watch("1")
		stream.ResponseWriter.(http.Flusher).Flush()
		replyDiscovery(initial[apps], appsDiscovery)
		task := a.expect("GET", deploymentPath+"/busy", nil)
		stop(a, syscall.SIGTERM)
		first := allRead(a)
		held(a, first, task, stream)
		// The leader group is still running. Its failure must cancel
		// the first hook and prevent both later hooks and release.
		task.reject(403)
		a.finish(true)
		disconnected(t, first)
		disconnected(t, stream)
	})
	for _, stage := range []string{"release", "lost-while-stopping", "hook-failure"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			a, w, probe, metrics := cohost(t, election+" --retry-period=1"+hooks+grace+"7000")
			a.leaseGet().reject(404)
			create, lease := a.leaseWrite("", "v1", 15, 0, "")
			create.reply(exchange{status: 201, response: lease})
			stream := a.leaderWatch()
			// A shared producer can open its WATCH before the controller
			// has indexed the initial snapshot and declared itself ready.
			managerMetrics(t, metrics, 1, map[string]controllerSamples{"dev-sync": {ready: 1}})
			checkProbe(t, probe, "GET", "/readyz", 200)
			peer, finishReview := w.pendingReview(t)
			stop(a, syscall.SIGTERM)
			first := allRead(a)
			checkDraining := func() {
				t.Helper()
				checkProbe(t, probe, "GET", "/readyz", 503)
				checkProbe(t, probe, "GET", "/healthz", 200)
				checkDrainMetrics(t, metrics, 1, 0)
			}
			checkDraining()
			rejectLateWebhook(t, w, nil, fmt.Sprintf("POST %s HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Length: 4096\r\nExpect: 100-continue\r\n\r\n", validatePath, w.address))
			if stage == "hook-failure" {
				first.reject(403)
				a.finish(true)
				disconnected(t, stream)
				w.checkClosed(t, peer)
				return
			}
			renewal := a.leaseGet()
			if stage == "lost-while-stopping" {
				renewal.ok(existingLease("taken", "replica-b", futureTime))
				a.finish(true)
				disconnected(t, first)
				disconnected(t, stream)
				w.checkClosed(t, peer)
				return
			}
			renewal.ok(lease)
			renew, current := a.leaseWrite("v1", "v2", 15, 0, lease["spec"].(object)["acquireTime"].(string))
			renew.ok(current)
			first.ok(indexedConfig("flushed", "3"))
			second := leaderRead(a)
			held(a, second, stream)
			checkDraining()
			second.ok(indexedDeployment("committed", "4", "config"))
			disconnected(t, stream)
			checkDraining()
			held(a)
			finishReview()
			read := a.leaseGet()
			w.checkClosed(t)
			for _, addr := range []string{probe, metrics} {
				if c, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
					c.Close()
					t.Fatalf("diagnostic listener %s still open during release", addr)
				}
			}
			read.ok(current)
			release, ack := expectLeaseRelease(a, "v2", 0)
			release.ok(ack)
			a.finish(false)
		})
	}
	for _, stage := range []string{"cold", "warm"} {
		t.Run("standby-"+stage, func(t *testing.T) {
			t.Parallel()
			opts := election + hooks + grace + "5000"
			if stage == "warm" {
				opts += " --leader-election-warmup"
			}
			a := start(t, opts)
			var acquire, stream request
			if stage == "warm" {
				l, page := warmupInitial(a, url.Values{"labelSelector": {label + "=true"}})
				acquire = l
				page.ok(personList("1"))
				stream = a.watch("1")
				stream.ResponseWriter.(http.Flusher).Flush()
			} else {
				acquire = a.leaseGet()
			}
			stop(a, syscall.SIGTERM)
			first := allRead(a)
			disconnected(t, acquire)
			first.ok(indexedConfig("flushed", "1"))
			a.finish(false)
			if stage == "warm" {
				disconnected(t, stream)
			}
		})
	}
	t.Run("discovery-interrupted", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", manager+hooks+grace+"5000", false)
		held := a.expect("GET", group, nil)
		stopManager(a, syscall.SIGTERM, held)
	})
	t.Run("failure-before-stop", func(t *testing.T) {
		a := start(t, manager+hooks+grace+"5000")
		a.page("").reject(403)
		a.finish(true)
	})
	for _, stage := range []string{"missing", "wrong-identity", "forbidden-leader"} {
		t.Run("error-"+stage, func(t *testing.T) {
			a := start(t, manager+hooks+grace+"5000")
			stream := a.leaderWatch()
			stop(a, syscall.SIGTERM)
			first := allRead(a)
			switch stage {
			case "missing":
				first.reject(404)
			case "wrong-identity":
				first.ok(indexedConfig("other", "1"))
			case "forbidden-leader":
				first.ok(indexedConfig("flushed", "1"))
				failure := exchange{}.reject(403)
				failure.response["message"] = privateMessage
				leaderRead(a).reply(failure)
			}
			a.finish(true)
			disconnected(t, stream)
			if bytes.Contains(a.output, []byte(privateMessage)) || bytes.Contains(a.output, []byte(a.token)) {
				t.Fatal("shutdown hook exposed a response body or credential")
			}
		})
	}
	for _, stage := range []string{"all", "leader"} {
		t.Run("deadline-"+stage, func(t *testing.T) {
			t.Parallel()
			a := start(t, election+" --retry-period=4"+hooks+grace+"1800")
			a.leaseGet().reject(404)
			create, mine := a.leaseWrite("", "v1", 15, 0, "")
			create.reply(exchange{status: 201, response: mine})
			stream := a.leaderWatch()
			begin := stop(a, syscall.SIGTERM)
			waiting := allRead(a)
			if stage == "leader" {
				// Spending part of the one budget in the first stage
				// must not arm a new full timeout for the next stage.
				time.Sleep(900 * time.Millisecond)
				waiting.ok(indexedConfig("flushed", "1"))
				waiting = leaderRead(a)
			}
			a.failed("graceful shutdown timeout")
			checkDelay(t, begin, 1650*time.Millisecond, 2450*time.Millisecond)
			disconnected(t, waiting)
			disconnected(t, stream)
		})
	}

	var many strings.Builder
	for i := range 32 {
		fmt.Fprintf(&many, "%stask-%d,all,v1,ConfigMap,dev,required", onStop, i)
	}
	for name, flags := range map[string]string{
		"one-shot":         devController + grace + "5000" + all,
		"missing-deadline": manager + all,
		"interval":         manager + grace + "5000" + all + ",0",
		"incomplete":       manager + grace + "5000" + onStop + "flush,all,v1,ConfigMap,dev",
		"unknown-mode":     manager + grace + "5000" + onStop + "flush,once,v1,ConfigMap,dev,one",
		"elected":          manager + grace + "5000" + onStop + "flush,elected,v1,ConfigMap,dev,one",
		"name":             manager + grace + "5000" + onStop + "bad.name,all,v1,ConfigMap,dev,one",
		"namespace":        manager + grace + "5000" + onStop + "flush,all,v1,ConfigMap,*,one",
		"key":              manager + grace + "5000" + onStop + "flush,all,v1,ConfigMap,dev,ns/one",
		"duplicate":        manager + grace + "5000" + all + all,
		"duplicate-task":   manager + grace + "5000" + all + " --monitor-object=flush,leader,v1,ConfigMap,dev,one,0",
		"duplicate-child":  manager + grace + "5000" + all + " --monitor-object=peer,leader,v1,ConfigMap,dev,one,0 --monitor-after=peer,flush,leader,v1,ConfigMap,dev,two,0",
		"child-of-hook":    manager + grace + "5000" + all + " --monitor-after=flush,child,all,v1,ConfigMap,dev,one,0",
		"capacity":         manager + grace + "5000" + many.String() + " --monitor-object=extra,all,v1,ConfigMap,dev,one,0",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", flags, false).finish(true)
		})
	}
}
