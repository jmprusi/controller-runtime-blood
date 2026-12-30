package conformance

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

const electionToken = fixtureSecret + "election"

// Use two independent trust roots and credentials, but a common request
// queue so a call to the wrong cluster or out of order fails immediately.
func dedicatedElectionClient(binary, election string) func(*testing.T, string, string) *reconcileAPI {
	const (
		configFlag    = "--leader-election-kubeconfig="
		contextFlag   = "--leader-election-context="
		workloadToken = fixtureSecret + "workload"
	)
	return func(t *testing.T, flags, variant string) *reconcileAPI {
		t.Helper()
		a := &reconcileAPI{root: people}
		t.Cleanup(func() {
			if a.queueAPI != nil && bytes.Contains(a.output, []byte(fixtureSecret)) {
				t.Error("manager disclosed a synthetic credential")
			}
		})
		a.queueAPI = startScripted(t, binary, func(main *httptest.Server) []string {
			queue := main.Config.Handler
			serve := func(s *httptest.Server, token string) string {
				cert, ca := clientChain(t, "127.0.0.1")
				s.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
				s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if strings.HasPrefix(r.URL.Path, election) != (token == electionToken) {
						t.Errorf("%s %s reached the wrong cluster", r.Method, r.URL.Path)
					}
					if auth := r.Header.Values("Authorization"); len(auth) != 1 || auth[0] != "Bearer "+token {
						t.Errorf("wrong credential for %s %s", r.Method, r.URL.Path)
					}
					queue.ServeHTTP(w, r)
				})
				s.StartTLS()
				return ca
			}
			mainCA := serve(main, workloadToken)
			second := httptest.NewUnstartedServer(queue)
			t.Cleanup(second.Close)
			leaseCA := serve(second, electionToken)
			dir := t.TempDir()
			write := func(name string, data []byte) string {
				p := filepath.Join(dir, name)
				if err := os.WriteFile(p, data, 0600); err != nil {
					t.Fatal(err)
				}
				return p
			}
			config := func(name, server, ca, token, current string) string {
				selected := "active"
				if token == workloadToken {
					selected = "main"
				}
				cfg := object{
					"apiVersion": "v1", "kind": "Config", "current-context": current,
					"clusters": []object{{"name": "local", "cluster": object{"server": server, "certificate-authority": strings.TrimPrefix(ca, "--ca-file=")}}},
					"users":    []object{{"name": "selected", "user": object{"token": token}}, {"name": "other", "user": object{"token": fixtureSecret + "unused"}}},
					"contexts": []object{{"name": selected, "context": object{"cluster": "local", "user": "selected", "namespace": "ignored"}}, {"name": "unused", "context": object{"cluster": "local", "user": "other"}}},
				}
				data, err := json.Marshal(cfg)
				if err != nil {
					t.Fatal(err)
				}
				return write(name, data)
			}
			var args []string
			current := "active"
			if variant == "override" {
				args = []string{"manager", "kubeconfig", "--kubeconfig=" + config("controller file", main.URL, mainCA, workloadToken, "unused"), "--context=main", contextFlag + "active"}
				current = "unused"
			} else {
				args = []string{"manager", main.URL, mainCA, "--token-file=" + write("workload token", []byte(workloadToken))}
			}
			args = append(args, strings.Fields(flags)...)
			if variant == "wrong-ca" {
				leaseCA = mainCA
			}
			path := config("election file", second.URL, leaseCA, electionToken, current)
			switch variant {
			case "empty-path":
				path = ""
			case "missing-file":
				path = filepath.Join(dir, "missing")
			case "bad-file":
				path = write("bad", []byte("malformed"))
			case "duplicate":
				args = append(args, configFlag+path)
			case "no-file":
				return append(args, contextFlag+"active")
			case "missing-context":
				args = append(args, contextFlag+"missing")
			case "empty-context":
				args = append(args, contextFlag)
			case "duplicate-context":
				args = append(args, contextFlag+"active", contextFlag+"active")
			}
			return append(args, configFlag+path)
		})
		return a
	}
}

func TestLeaderElectionClient(t *testing.T) {
	binary := clientBinary(t)
	const (
		workload = "/apis/lab.example/v1"
		election = "/apis/" + leaseVersion
		monitor  = " --monitor-object=check,all,v1,ConfigMap,dev,required,0"
	)
	start := dedicatedElectionClient(binary, election)
	leaseResources := func() object {
		return object{"apiVersion": "v1", "kind": "APIResourceList", "groupVersion": leaseVersion,
			"resources": []object{{"name": "leases", "kind": "Lease", "namespaced": true}}}
	}
	for _, mode := range []string{"direct", "override"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			a := start(t, fastElection+" --leader-election-release-on-cancel", mode)
			a.discover(workload, groupDiscovery, people)
			a.expect("GET", election, nil).ok(leaseResources())
			l := a.createLease()
			s := a.leaderWatch()
			s.sendEvent("ADDED", ownerRoot("kai"))
			a.get("kai").reject(404)
			a.leaseGet().ok(l)
			renew, updated := a.leaseWrite("v1", "v2", 3, 0, l["spec"].(object)["acquireTime"].(string))
			renew.ok(updated)
			if err := a.cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			read := a.leaseGet()
			disconnected(t, s)
			read.ok(updated)
			release := a.expect("PATCH", leasePath, nil)
			body := readPatch(t, release.Request)
			meta, _ := body["metadata"].(object)
			spec, _ := body["spec"].(object)
			if meta["resourceVersion"] != "v2" || spec["holderIdentity"] != "" {
				t.Fatalf("invalid release %v", body)
			}
			release.ok(leaseObject("v3", spec))
			a.finish(false)
		})
	}
	t.Run("monitor-on-workload", func(t *testing.T) {
		a := start(t, electionArgs+monitor, "")
		a.discover(workload, groupDiscovery, people)
		a.expect("GET", election, nil).ok(leaseResources())
		r, s := a.receive("GET", "Lease or monitor"), a.receive("GET", "Lease or monitor")
		if r.URL.Path == leasePath {
			r, s = s, r
		}
		if r.Method != "GET" || s.Method != "GET" || r.URL.Path != "/api/v1" || s.URL.Path != leasePath {
			t.Fatalf("unexpected monitor and Lease requests %s, %s", r.URL, s.URL)
		}
		a.checkRequest(r, nil)
		a.checkRequest(s, nil)
		r.ResponseWriter.Write([]byte(coreDiscovery))
		close(r.done)
		monitorGet := a.expect("GET", configsPath+"/required", nil)
		stopManager(a, syscall.SIGTERM, monitorGet, s)
	})
	for _, mode := range []string{"denied", "missing", "wrong-plural", "wrong-scope", "wrong-version", "ambiguous", "wrong-ca"} {
		t.Run("discovery-"+mode, func(t *testing.T) {
			a := start(t, electionArgs+monitor, mode)
			a.discover(workload, groupDiscovery, people)
			if mode != "wrong-ca" {
				read := a.expect("GET", election, nil)
				res := leaseResources()
				row := res["resources"].([]object)[0]
				switch mode {
				case "missing":
					res["resources"] = []object{}
				case "wrong-plural":
					row["name"] = "notleases"
				case "wrong-scope":
					row["namespaced"] = false
				case "wrong-version":
					res["groupVersion"] = "coordination.k8s.io/v2"
				case "ambiguous":
					res["resources"] = []object{row, row}
				}
				if mode == "denied" {
					err := exchange{}.reject(403)
					err.response["message"] = electionToken
					read.reply(err)
				} else {
					read.ok(res)
				}
			}
			a.finish(true)
		})
	}
	for _, client := range []string{"default", "override"} {
		for _, mode := range []string{"embedded", "wire-forbidden", "wrong-reason", "wrong-code"} {
			t.Run("not-found-"+client+"-"+mode, func(t *testing.T) {
				var a *reconcileAPI
				if client == "default" {
					a = startRuntime(t, binary, "manager", electionArgs, false)
				} else {
					a = start(t, electionArgs, "")
				}
				a.discover(workload, groupDiscovery, people)
				if client == "override" {
					a.expect("GET", election, nil).ok(leaseResources())
				}
				err := exchange{}.reject(404)
				switch mode {
				case "embedded":
					err.status = 200
				case "wire-forbidden":
					err.status = 403
				case "wrong-reason":
					err.response["reason"] = "Forbidden"
				case "wrong-code":
					err.response["code"] = 403
				}
				a.leaseGet().reply(err)
				a.finish(true)
			})
		}
	}
	t.Run("workload-failure-first", func(t *testing.T) {
		a := start(t, electionArgs+monitor, "")
		a.expect("GET", workload, nil).reject(403)
		a.finish(true)
	})
	for _, mode := range []string{"no-election", "empty-path", "missing-file", "bad-file", "duplicate", "no-file", "missing-context", "empty-context", "duplicate-context"} {
		t.Run("invalid-"+mode, func(t *testing.T) {
			flags := electionArgs
			if mode == "no-election" {
				flags = devController + " --watch"
			}
			start(t, flags, mode).finish(true)
		})
	}
}
