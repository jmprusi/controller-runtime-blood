package conformance

import (
	"bytes"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const fixtureSecret = "synthetic-only.token-"

type accountAPI struct {
	*reconcileAPI
	dir       string
	projected bool
	revision  int
}

// Kubernetes projected volumes replace the ..data symlink, leaving the token
// symlink untouched. A plain --token-file instead gets atomic file renames.
func (a *accountAPI) issue(t *testing.T, value string) {
	t.Helper()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	token := filepath.Join(a.dir, "token")
	next := filepath.Join(a.dir, "next")
	a.revision++
	if a.projected {
		d := fmt.Sprintf("issued-%d", a.revision)
		check(os.Mkdir(filepath.Join(a.dir, d), 0700))
		check(os.WriteFile(filepath.Join(a.dir, d, "token"), []byte(value), 0600))
		check(os.Symlink(d, next))
		check(os.Rename(next, filepath.Join(a.dir, "..data")))
		if a.revision == 1 {
			check(os.Symlink("..data/token", token))
		}
	} else {
		check(os.WriteFile(next, []byte(value), 0600))
		check(os.Rename(next, token))
	}
	a.token = strings.TrimSpace(value)
}

func (a *accountAPI) rotate(t *testing.T) {
	t.Helper()
	a.issue(t, fmt.Sprintf("%s%d\n", fixtureSecret, a.revision+1))
}

func TestServiceAccount(t *testing.T) {
	binary := clientBinary(t)
	const (
		client    = "client get " + personArgs + " --name=kai"
		discovery = "/apis/lab.example/v1"
	)
	start := func(t *testing.T, projected bool, command, problem string) *accountAPI {
		t.Helper()
		cert, caFlag := clientChain(t, "127.0.0.1")
		ca := strings.TrimPrefix(caFlag, "--ca-file=")
		dir := filepath.Dir(ca)
		caPath := filepath.Join(dir, "ca.crt")
		token := filepath.Join(dir, "token")
		if err := os.Rename(ca, caPath); err != nil {
			t.Fatal(err)
		}
		a := &accountAPI{reconcileAPI: &reconcileAPI{root: people}, dir: dir, projected: projected}
		a.rotate(t)
		t.Cleanup(func() {
			if a.queueAPI != nil && bytes.Contains(a.output, []byte(fixtureSecret)) {
				t.Error("credential disclosed in process output")
			}
		})
		// Do not inherit host Kubernetes settings, credentials or proxy variables.
		a.queueAPI = startScriptedEnv(t, binary, func(s *httptest.Server) ([]string, []string) {
			s.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
			s.StartTLS()
			host, port, err := net.SplitHostPort(s.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			endpoint := s.URL
			accountFlag := "--service-account-dir=" + dir
			flags := []string{"--ca-file=" + caPath, "--token-file=" + token}
			if projected {
				endpoint = "in-cluster"
				flags = []string{accountFlag}
			}
			switch problem {
			case "no-host":
				host = ""
			case "no-port":
				port = ""
			case "host-path":
				host += "/not-allowed"
			case "host-userinfo":
				host = "fake@" + host
			case "host-with-port":
				host += ":" + port
			case "port-zero":
				port = "0"
			case "port-range":
				port = "65536"
			case "port-signed":
				port = "+" + port
			case "conflict-ca":
				flags = append(flags, "--ca-file="+caPath)
			case "conflict-token":
				flags = append(flags, "--token-file="+token)
			case "duplicate-dir":
				flags = append(flags, accountFlag)
			case "https-dir":
				endpoint = s.URL
			case "missing-ca":
				if err := os.Remove(caPath); err != nil {
					t.Fatal(err)
				}
			case "missing-token":
				if err := os.Remove(token); err != nil {
					t.Fatal(err)
				}
			}
			fields := strings.Fields(command)
			args := append([]string{fields[0], endpoint}, fields[1:]...)
			env := []string{"PATH=", "HOME=" + dir, "KUBECONFIG=" + filepath.Join(dir, "unused")}
			if host != "" {
				env = append(env, "KUBERNETES_SERVICE_HOST="+host)
			}
			if port != "" {
				env = append(env, "KUBERNETES_SERVICE_PORT="+port)
			}
			return append(args, flags...), env
		})
		return a
	}
	// Rotate before replying, so even a request on a reused connection must
	// use the new token. Never send the old Authorization header as fallback.
	discover := func(a *accountAPI, path, body string) {
		a.t.Helper()
		r := a.expect("GET", path, nil)
		a.rotate(a.t)
		io.WriteString(r.ResponseWriter, body)
		close(r.done)
	}
	for _, mode := range []string{"in-cluster", "https"} {
		projected := mode == "in-cluster"
		t.Run(mode+"-client", func(t *testing.T) {
			a := start(t, projected, client, "")
			discover(a, discovery, groupDiscovery)
			p := ownerRoot("kai")
			a.get("kai").ok(p)
			a.finish(false)
		})
		t.Run(mode+"-reconcile-retry", func(t *testing.T) {
			a := start(t, projected, "reconcile "+personArgs+" --cache --retry-base-ms=20", "")
			discover(a, discovery, groupDiscovery)
			page := a.page("")
			a.rotate(t)
			page.ok(personList("root", personObject("kai", "1", object{"message": "first"}, nil)))
			first := a.patch("kai", "1", object{key: "first"})
			a.rotate(t)
			first.reject(409)
			r := a.get("kai")
			a.rotate(t)
			p := personObject("kai", "2", object{"message": "fresh"}, nil)
			r.ok(p)
			a.patch("kai", "2", object{key: "fresh"}).ok(p)
			a.finish(false)
		})
		t.Run(mode+"-manager-watch", func(t *testing.T) {
			a := start(t, projected, "manager "+devController+" --watch --cache", "")
			discover(a, discovery, groupDiscovery)
			page := a.page("")
			a.rotate(t)
			page.ok(personList("root"))
			stream := a.watch("root")
			a.rotate(t)
			p := personObject("kai", "1", object{"message": "hi"}, nil)
			stream.sendEvent("ADDED", p)
			a.patch("kai", "1", object{key: "hi"}).ok(p)
			a.rotate(t)
			close(stream.done)
			a.watch("1").reject(403)
			a.failed("dev-sync", "403")
		})
		t.Run(mode+"-operator", func(t *testing.T) {
			a := start(t, projected, "operator dev", "")
			discover(a, discovery, greetingDiscovery)
			r := a.expect("GET", greetings, nil)
			a.rotate(t)
			p := greeting("kai", "1", "hello", greetingFinalizer)
			r.ok(greetingList("roots", p))
			discover(a, "/api/v1", coreDiscovery)
			child := a.expect("GET", configsPath+"/kai", nil)
			a.rotate(t)
			child.ok(greetingConfig(p, "2", "hello"))
			operatorMutation(a.reconcileAPI, "PATCH", greetings+"/kai/status", object{"metadata": object{"resourceVersion": "1"}, "status": greetingStatus(3, "Reconciled")}).ok(p)
			a.finish(false)
		})
		for problem, command := range map[string]string{
			"missing":      client,
			"leading-nbsp": client,
			"leading-vt":   client,
			"empty":        "manager " + devController,
			"injection":    "reconcile " + personArgs,
			"oversized":    "operator dev",
		} {
			t.Run(mode+"-rotated-"+problem, func(t *testing.T) {
				a := start(t, projected, command, "")
				r := a.expect("GET", discovery, nil)
				resources := groupDiscovery
				switch problem {
				case "leading-nbsp":
					a.issue(t, "\u00a0"+fixtureSecret+"bad")
				case "leading-vt":
					a.issue(t, "\v"+fixtureSecret+"bad")
				case "missing":
					if err := os.Remove(filepath.Join(a.dir, "token")); err != nil {
						t.Fatal(err)
					}
				case "empty":
					a.issue(t, " \n")
				case "injection":
					a.issue(t, fixtureSecret+"bad\r\nX-Injected: yes")
				case "oversized":
					a.issue(t, strings.Repeat("x", 65537))
					resources = greetingDiscovery
				}
				io.WriteString(r.ResponseWriter, resources)
				close(r.done)
				a.finish(true)
			})
		}
	}
	for _, problem := range []string{"no-host", "no-port", "host-path", "host-userinfo", "host-with-port", "port-zero", "port-range", "port-signed", "conflict-ca", "conflict-token", "duplicate-dir", "https-dir", "missing-ca", "missing-token"} {
		t.Run("invalid-"+problem, func(t *testing.T) { start(t, true, client, problem).finish(true) })
	}
}
