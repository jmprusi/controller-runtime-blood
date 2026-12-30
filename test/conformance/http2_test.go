package conformance

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// Assert the actual wire protocol on every request. Connection reuse is
// independent of negotiation, including while a WATCH is still open.
func startProtocolServer(t *testing.T, s *httptest.Server, leaf tls.Certificate, mode string) *atomic.Int32 {
	t.Helper()
	authority := s.Listener.Addr().String()
	handshakes := new(atomic.Int32)
	s.EnableHTTP2 = mode != "no-alpn"
	s.TLS = &tls.Config{
		Certificates: []tls.Certificate{leaf}, MinVersion: tls.VersionTLS13,
		NextProtos:         []string{"h2", "http/1.1"},
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { handshakes.Add(1); return nil, nil },
	}
	if !s.EnableHTTP2 {
		s.TLS.NextProtos = []string{"http/1.1"}
	}
	s.Config.ErrorLog = log.New(io.Discard, "", 0)
	handler := s.Config.Handler
	s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		major := 2
		if mode == "default" {
			major = 1
		}
		if r.ProtoMajor != major || r.TLS == nil || r.TLS.Version != tls.VersionTLS13 || major == 2 && r.TLS.NegotiatedProtocol != "h2" {
			t.Errorf("wrong protocol for %s: %s", r.URL, r.Proto)
		}
		if r.Host != authority {
			t.Errorf("authority %q want %q", r.Host, authority)
		}
		if mode == "proxy" && r.TLS.ServerName != "api.example.test" {
			t.Error("wrong TLS server name")
		}
		handler.ServeHTTP(w, r)
	})
	s.StartTLS()
	return handshakes
}

func TestHTTP2(t *testing.T) {
	binary := clientBinary(t)
	const (
		get       = "client get " + personArgs + " --name=kai"
		discovery = "/apis/lab.example/v1"
		prefix    = "/k8s/clusters/a"
		pods      = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"pods","kind":"Pod","namespaced":true},{"name":"pods/log","kind":"Pod","namespaced":true,"verbs":["get"]}]}`
		logPath   = "/api/v1/namespaces/dev/pods/api-1/log"
	)
	start := func(t *testing.T, command, mode string) (*accountAPI, *atomic.Int32) {
		t.Helper()
		host := "127.0.0.1"
		switch mode {
		case "proxy":
			host = "api.example.test"
		case "wrong-host":
			host = "127.0.0.2"
		}
		cert, flag := clientChain(t, host)
		ca := strings.TrimPrefix(flag, "--ca-file=")
		dir := filepath.Dir(ca)
		a := &accountAPI{reconcileAPI: &reconcileAPI{root: people}, dir: dir, projected: mode == "in-cluster"}
		a.rotate(t)
		t.Cleanup(func() {
			if a.queueAPI != nil && bytes.Contains(a.output, []byte(fixtureSecret)) {
				t.Error("credential disclosed")
			}
		})
		var handshakes *atomic.Int32
		a.queueAPI = startScriptedEnv(t, binary, func(s *httptest.Server) ([]string, []string) {
			handshakes = startProtocolServer(t, s, cert, mode)
			fields := strings.Fields(command)
			endpoint := s.URL
			flags := []string{flag, "--token-file=" + filepath.Join(dir, "token")}
			env := []string{"PATH=", "HOME=" + dir, "KUBECONFIG=" + filepath.Join(dir, "unused")}
			switch mode {
			case "in-cluster":
				endpoint = mode
				if err := os.Rename(ca, filepath.Join(dir, "ca.crt")); err != nil {
					t.Fatal(err)
				}
				host, port, err := net.SplitHostPort(s.Listener.Addr().String())
				if err != nil {
					t.Fatal(err)
				}
				flags = []string{"--service-account-dir=" + dir}
				env = append(env, "KUBERNETES_SERVICE_HOST="+host, "KUBERNETES_SERVICE_PORT="+port)
			case "proxy":
				endpoint = "kubeconfig"
				cfg := object{"apiVersion": "v1", "kind": "Config", "current-context": "dev",
					"contexts": []object{{"name": "dev", "context": object{"cluster": "api", "user": "demo"}}},
					"clusters": []object{{"name": "api", "cluster": object{"server": s.URL + prefix, "tls-server-name": host, "certificate-authority": "ca.pem"}}},
					"users":    []object{{"name": "demo", "user": object{"tokenFile": "token"}}}}
				data, err := json.Marshal(cfg)
				if err != nil {
					t.Fatal(err)
				}
				path := filepath.Join(dir, "cfg")
				if err := os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
				flags = []string{"--kubeconfig=" + path, "--kubeconfig-server-options"}
			case "other-ca":
				_, flags[0] = clientChain(t, "127.0.0.1")
			case "no-ca":
				flags = flags[1:]
			}
			if mode != "default" && !strings.Contains(command, "--http2=") {
				flags = append(flags, "--http2")
			}
			args := append([]string{fields[0], endpoint}, fields[1:]...)
			return append(args, flags...), env
		})
		return a, handshakes
	}
	for _, mode := range []string{"default", "direct", "proxy", "in-cluster"} {
		t.Run(mode, func(t *testing.T) {
			a, _ := start(t, get, mode)
			base := ""
			if mode == "proxy" {
				base = prefix
			}
			r := a.expect("GET", base+discovery, nil)
			a.rotate(t)
			io.WriteString(r.ResponseWriter, groupDiscovery)
			close(r.done)
			a.expect("GET", base+people+"/kai", nil).ok(ownerRoot("kai"))
			a.finish(false)
			want, _ := json.Marshal(ownerRoot("kai"))
			checkClientJSON(t, a.output, string(want))
		})
	}
	for _, mode := range []string{"no-alpn", "wrong-host", "other-ca", "no-ca"} {
		t.Run("reject-"+mode, func(t *testing.T) {
			a, handshakes := start(t, get, mode)
			a.finish(true)
			if mode == "no-alpn" && handshakes.Load() == 0 {
				t.Fatal("did not attempt negotiation")
			}
		})
	}
	for name, extra := range map[string]string{"duplicate": " --http2", "assigned": " --http2=true"} {
		t.Run("invalid-"+name, func(t *testing.T) {
			a, handshakes := start(t, get+extra, "direct")
			a.finish(true)
			if handshakes.Load() != 0 {
				t.Fatal("invalid flag reached server")
			}
		})
	}
	for name, args := range map[string]string{"client": "get " + personArgs + " --name=kai", "manager": devController, "operator": "dev", "reconcile": personArgs, "requests": personVersion + " Person dev"} {
		t.Run("plaintext-"+name, func(t *testing.T) { startRuntime(t, binary, name, args+" --http2", false).finish(true) })
	}
	t.Run("manager-election-watch-event", func(t *testing.T) {
		a, _ := start(t, "manager "+electionArgs+" --cache --share-informers --record-events --retry-period=7", "direct")
		a.discover(discovery, groupDiscovery, people)
		a.leaseGet().reject(404)
		create, lease := a.leaseWrite("", "lease-1", 15, 0, "")
		create.reply(exchange{status: 201, response: lease})
		s := a.leaderWatch()
		p := repairTarget("dev")
		eventData, _ := json.Marshal(event("ADDED", p))
		// A watch event may span several HTTP/2 DATA frames. The watch
		// remains open through the optimistic patch and the Event write.
		for _, chunk := range [][]byte{eventData[:5], eventData[5:21], append(eventData[21:], '\n')} {
			s.ResponseWriter.Write(chunk)
			s.ResponseWriter.(http.Flusher).Flush()
		}
		a.patch("kai", "2", object{key: privateMessage}).ok(p)
		r := a.expectEvent("dev-sync", "replica-a", p)
		r.WriteHeader(http.StatusNoContent)
		close(r.done)
		stopManager(a.reconcileAPI, syscall.SIGTERM, s)
	})
	t.Run("operator", func(t *testing.T) {
		a, _ := start(t, "operator dev", "in-cluster")
		p := greeting("kai", "1", "hello", greetingFinalizer)
		a.discover(discovery, greetingDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("roots", p))
		a.discover("/api/v1", coreDiscovery, greetings)
		a.expect("GET", configsPath+"/kai", nil).reject(404)
		operatorMutation(a.reconcileAPI, "POST", configsPath, greetingConfig(p, "", "hello")).reply(exchange{status: 201, response: greetingConfig(p, "2", "hello")})
		operatorMutation(a.reconcileAPI, "PATCH", greetings+"/kai/status", object{"metadata": object{"resourceVersion": "1"}, "status": greetingStatus(3, "Reconciled")}).ok(p)
		a.finish(false)
	})
	t.Run("retry-after", func(t *testing.T) {
		a, _ := start(t, "reconcile "+personArgs, "direct")
		a.discover(discovery, groupDiscovery, people)
		p := repairTarget("dev")
		a.page("").ok(personList("items", p))
		first := a.get("kai")
		first.ResponseWriter.Header().Set("Retry-After", "1")
		begin := time.Now()
		first.reject(429)
		again := a.get("kai")
		checkDelay(t, begin, 900*time.Millisecond, 3*time.Second)
		again.ok(p)
		a.patch("kai", "2", object{key: privateMessage}).ok(p)
		a.finish(false)
	})
	t.Run("requests-cancel", func(t *testing.T) {
		a, _ := start(t, "requests "+personVersion+" Person dev --watch", "direct")
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("items"))
		r := a.scopedWatches(map[string]watchScope{"items": {people, false}})["items"]
		r.sendEvent("ADDED", ownerRoot("kai"))
		stopManager(a.reconcileAPI, syscall.SIGTERM, r, a.get("kai"))
	})
	t.Run("rollout-dynamic-watch", func(t *testing.T) {
		a, _ := start(t, "rollout dev --watch", "direct")
		a.discover("/apis/apps/v1", rolloutDiscovery, deploymentPath)
		q := url.Values{"labelSelector": {reloadLabel + "=true"}}
		a.expect("GET", deploymentPath, q).ok(ownedList("Deployment", "root"))
		q.Set("watch", "true")
		q.Set("allowWatchBookmarks", "true")
		q.Set("resourceVersion", "root")
		stream := a.expect("GET", deploymentPath, q)
		p := rolloutRoot("Deployment", "1", object{"volumes": []object{{"configMap": object{"name": "site"}}}}, "")
		stream.sendEvent("ADDED", p)
		a.discover("/api/v1", coreDiscovery, deploymentPath)
		a.expect("GET", configsPath, nil).ok(snapshot("items").response)
		dependency := dynamicSyncedAt(a.reconcileAPI, deploymentPath+"/app", configsPath, "items", p)
		rolloutPatch(a.reconcileAPI, deploymentPath, "1", `{"site":null}`).ok(p)
		stopManager(a.reconcileAPI, syscall.SIGTERM, stream, dependency)
	})
	for _, code := range []int{200, 204} {
		t.Run("logs-"+http.StatusText(code), func(t *testing.T) {
			a, _ := start(t, "client logs v1 Pod --namespace=dev --name=api-1", "direct")
			a.discover("/api/v1", pods, logPath)
			r := a.expect("GET", logPath, nil)
			expectAccept(t, r, "application/json")
			if code == 204 {
				r.ResponseWriter.Header().Del("Content-Type")
				r.WriteHeader(code)
				close(r.done)
				a.finish(false)
				if len(a.output) != 0 {
					t.Fatal("unscheduled Pod returned unexpected log data")
				}
			} else {
				r.ok(object{"kind": "Pod", "private": fixtureSecret})
				a.finish(true)
			}
		})
	}
	t.Run("gzip-and-trailer", func(t *testing.T) {
		a, _ := start(t, get, "direct")
		a.discover(discovery, groupDiscovery, people)
		r := a.get("kai")
		r.ResponseWriter.Header().Set("Content-Encoding", "gzip")
		r.ResponseWriter.Header().Set("Trailer", "X-Finished")
		z := gzip.NewWriter(r.ResponseWriter)
		if _, err := io.WriteString(z, person); err != nil {
			t.Fatal(err)
		}
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
		r.ResponseWriter.Header().Set("X-Finished", "yes")
		close(r.done)
		a.finish(false)
		checkClientJSON(t, a.output, person)
	})

	t.Run("structured-status", func(t *testing.T) {
		a, _ := start(t, get+" --status-json", "direct")
		a.discover(discovery, groupDiscovery, people)
		const status = `{"kind":"Status","apiVersion":"v1","status":"Failure","code":429,"reason":"TooManyRequests","message":"slow down","details":{"retryAfterSeconds":7}}`
		r := a.get("kai")
		r.WriteHeader(429)
		io.WriteString(r.ResponseWriter, status)
		close(r.done)
		a.finish(true)
		checkClientJSON(t, a.output, status)
	})
	t.Run("redirect-refused", func(t *testing.T) {
		a, _ := start(t, get, "direct")
		a.discover(discovery, groupDiscovery, people)
		r := a.get("kai")
		r.ResponseWriter.Header().Set("Location", people+"/other")
		r.WriteHeader(307)
		close(r.done)
		a.failed("307")
	})
	t.Run("flow-control-both-directions", func(t *testing.T) {
		cert, ca := clientChain(t, "127.0.0.1")
		// More than the default 64KiB window and Go's 1MiB request window.
		body := strings.Replace(person, "é", strings.Repeat("é", 600000), 1)
		reply := strings.Replace(body, "9007199254740993", "9007199254740994", 1)
		runClientAt(t, binary, clientCase{"create " + personArgs, body, "POST", people, "application/json", 201, reply, ""}, func(h http.Handler) clientEndpoint {
			s := httptest.NewUnstartedServer(h)
			startProtocolServer(t, s, cert, "direct")
			t.Cleanup(s.Close)
			return clientEndpoint{address: s.URL, flags: []string{ca, "--http2"}}
		})
	})
	t.Run("stream-reset", func(t *testing.T) {
		cert, ca := clientChain(t, "127.0.0.1")
		var calls atomic.Int32
		s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			switch {
			case n == 1 && r.RequestURI == discovery:
				io.WriteString(w, groupDiscovery)
			case n == 2 && r.RequestURI == people+"/kai":
				// Even a complete-looking JSON object is not a successful GET
				// if the HTTP/2 stream ends with RST_STREAM rather than END_STREAM.
				io.WriteString(w, person)
				w.(http.Flusher).Flush()
				panic(http.ErrAbortHandler)
			default:
				t.Errorf("unexpected request %s", r.URL)
			}
		}))
		startProtocolServer(t, s, cert, "direct")
		defer s.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, binary, "client", s.URL, "get", personVersion, "Person", "--namespace=dev", "--name=kai", ca, "--http2")
		out, err := cmd.Output()
		if err == nil || ctx.Err() != nil || cmd.ProcessState == nil || !cmd.ProcessState.Exited() || len(out) != 0 || calls.Load() != 2 {
			t.Fatalf("expected failed reset after two requests, got %v, %d bytes, %d requests", err, len(out), calls.Load())
		}
	})
	for _, logs := range []bool{false, true} {
		name, resource, doc, url := "watch", discovery, groupDiscovery, people+"?watch=true"
		args := []string{"watch", personVersion, "Person", "--namespace=dev"}
		first, last, media := added+"\n", bookmark+"\n", "application/json"
		if logs {
			name, resource, doc, url = "logs", "/api/v1", pods, logPath+"?follow=true"
			args = []string{"logs", "v1", "Pod", "--namespace=dev", "--name=api-1", "--follow"}
			first, last, media = "\x00\xffhead", "\n"+strings.Repeat("é", 80000)+"tail", "text/plain"
		}
		t.Run("stream-"+name, func(t *testing.T) {
			cert, ca := clientChain(t, "127.0.0.1")
			printed := make(chan struct{})
			var calls atomic.Int32
			s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				if n == 1 && r.RequestURI == resource {
					w.Header().Set("Content-Type", "application/json")
					io.WriteString(w, doc)
					return
				}
				if n != 2 || r.Method != "GET" || r.RequestURI != url {
					t.Errorf("unexpected %s", r.URL)
					w.WriteHeader(400)
					return
				}
				w.Header().Set("Content-Type", media)
				for _, fragment := range []string{first[:3], first[3:]} {
					io.WriteString(w, fragment)
					w.(http.Flusher).Flush()
				}
				select {
				case <-printed:
				case <-time.After(4 * time.Second):
					t.Error("buffered until EOF")
					return
				case <-r.Context().Done():
					t.Error("premature disconnect")
					return
				}
				io.WriteString(w, last)
			}))
			startProtocolServer(t, s, cert, "direct")
			defer s.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			cli := append([]string{"client", s.URL}, args...)
			cmd := exec.CommandContext(ctx, binary, append(cli, ca, "--http2")...)
			pipe, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			reader := bufio.NewReader(io.LimitReader(pipe, int64(len(first)+len(last)+4096)))
			if logs {
				prefix := make([]byte, len(first))
				if _, err := io.ReadFull(reader, prefix); err != nil || string(prefix) != first {
					t.Errorf("expected raw prefix: %v", err)
				}
			} else {
				line, err := reader.ReadBytes('\n')
				if err != nil {
					t.Error(err)
				}
				checkClientJSON(t, line, first)
			}
			close(printed)
			tail, err := io.ReadAll(reader)
			if err != nil {
				t.Error(err)
			}
			if err := cmd.Wait(); err != nil || calls.Load() != 2 {
				t.Fatalf("stream exit %v after %d requests", err, calls.Load())
			}
			if logs {
				if string(tail) != last {
					t.Fatalf("wrong log suffix (%d bytes)", len(tail))
				}
			} else {
				checkClientJSON(t, tail, last)
			}
		})
	}
}
