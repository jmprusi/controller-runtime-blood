package conformance

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
)

func TestKubeconfigServerOptions(t *testing.T) {
	binary := clientBinary(t)
	const (
		option     = "--kubeconfig-server-options"
		client     = "client get " + personArgs + " --name=kai"
		serverName = "api.cluster.example"
		prefix     = "/k8s/clusters/dev_01.~blue-2"
		discovery  = "/apis/lab.example/v1"
		ip         = "127.0.0.1"
		token      = fixtureSecret + "proxy"
	)
	// The TCP endpoint is always a loopback IP. Only certificate verification
	// and SNI should use the DNS override. Never dial the synthetic DNS name.
	type settings struct{ path, override, san, variant string }
	start := func(t *testing.T, command string, opt settings) (*reconcileAPI, *atomic.Int32) {
		t.Helper()
		handshakes := new(atomic.Int32)
		if opt.san == "" {
			opt.san = ip
		}
		cert, ca := clientChain(t, opt.san)
		home := filepath.Dir(strings.TrimPrefix(ca, "--ca-file="))
		a := &reconcileAPI{root: strings.TrimSuffix(opt.path, "/") + people, token: token}
		t.Cleanup(func() {
			if a.queueAPI != nil && bytes.Contains(a.output, []byte(fixtureSecret)) {
				t.Error("credential disclosed")
			}
		})
		a.queueAPI = startScriptedEnv(t, binary, func(s *httptest.Server) ([]string, []string) {
			authority := s.Listener.Addr().String()
			next := s.Config.Handler
			s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Host != authority {
					t.Errorf("Host %q, want %q", r.Host, authority)
				}
				sni := opt.override
				if net.ParseIP(sni) != nil {
					sni = ""
				}
				if r.TLS == nil || r.TLS.ServerName != sni {
					t.Errorf("unexpected SNI, want %q", sni)
				}
				next.ServeHTTP(w, r)
			})
			s.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13, GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { handshakes.Add(1); return nil, nil }}
			s.StartTLS()
			cluster := object{"server": s.URL + opt.path, "certificate-authority": "ca.pem"}
			if opt.override != "" {
				cluster["tls-server-name"] = opt.override
			}
			cfg := object{"apiVersion": "v1", "kind": "Config", "current-context": "dev",
				"contexts": []object{{"name": "dev", "context": object{"cluster": "api", "user": "demo"}}},
				"clusters": []object{{"name": "api", "cluster": cluster}},
				"users":    []object{{"name": "demo", "user": object{"token": token}}}}
			write := func(name string, v object) string {
				b, err := json.Marshal(v)
				if err != nil {
					t.Fatal(err)
				}
				target := filepath.Join(home, name)
				if err := os.WriteFile(target, b, 0600); err != nil {
					t.Fatal(err)
				}
				return target
			}
			fields := strings.Fields(command)
			endpoint := "kubeconfig"
			options := []string{option}
			switch opt.variant {
			case "strict":
				options = nil
			case "duplicate":
				options = append(options, option)
			case "assigned":
				options = []string{option + "=true"}
			case "unsafe":
				cluster["insecure-skip-tls-verify"] = true
			case "proxy":
				cluster["proxy-url"] = s.URL
			case "wrong-type":
				cluster["tls-server-name"] = false
			case "https":
				endpoint = s.URL
				options = append(options, ca)
			}
			if opt.variant == "list" {
				part := object{"apiVersion": "v1", "kind": "Config", "clusters": cfg["clusters"]}
				delete(cfg, "clusters")
				options = append(options, "--kubeconfig-list="+write("main", cfg)+":"+write("cluster", part))
			} else if opt.variant != "https" {
				options = append(options, "--kubeconfig="+write("config", cfg))
			}
			args := append([]string{fields[0], endpoint}, fields[1:]...)
			return append(args, options...), []string{"PATH=", "HOME=" + home, "KUBECONFIG=" + filepath.Join(home, "unused")}
		})
		return a, handshakes
	}
	for name, opt := range map[string]settings{
		"dns-and-prefix": {prefix, serverName, serverName, ""},
		"dns-only":       {"", serverName, serverName, ""},
		"prefix-only":    {path: prefix},
		"origin":         {path: "/"},
		"list":           {prefix, serverName, serverName, "list"},
		"ip-override":    {prefix, "127.0.0.2", "127.0.0.2", ""},
	} {
		t.Run(name, func(t *testing.T) {
			a, _ := start(t, client, opt)
			a.discover(strings.TrimSuffix(opt.path, "/")+discovery, groupDiscovery, a.root)
			a.get("kai").ok(ownerRoot("kai"))
			a.finish(false)
		})
	}
	t.Run("manager-relist", func(t *testing.T) {
		a, _ := start(t, "manager "+devController+sharedFlags, settings{prefix, serverName, serverName, "list"})
		a.discover(prefix+discovery, groupDiscovery, a.root)
		page := personList("first")
		page["metadata"].(object)["continue"] = "page+/="
		a.page("").ok(page)
		a.page("page+/=").ok(personList("first"))
		stream := a.watch("first")
		p := personObject("kai", "1", object{"message": "hi"}, nil)
		stream.sendEvent("ADDED", p)
		a.patch("kai", "1", object{key: "hi"}).ok(p)
		stream.sendEvent("ERROR", exchange{}.reject(410).response)
		close(stream.done)
		a.page("").ok(personList("next"))
		stopManager(a, syscall.SIGTERM, a.watch("next"))
	})
	t.Run("redirect", func(t *testing.T) {
		a, _ := start(t, client, settings{prefix, serverName, serverName, ""})
		r := a.expect("GET", prefix+discovery, nil)
		r.ResponseWriter.Header().Set("Location", discovery)
		r.reject(307)
		a.finish(true)
	})
	for name, opt := range map[string]settings{
		"wrong-certificate": {prefix, serverName, ip, ""},
		"wrong-host":        {prefix, "", "127.0.0.2", ""},
	} {
		t.Run(name, func(t *testing.T) {
			a, n := start(t, client, opt)
			a.finish(true)
			if n.Load() == 0 {
				t.Fatal("did not attempt a verified connection")
			}
		})
	}
	reject := func(t *testing.T, opt settings) {
		t.Helper()
		a, n := start(t, client, opt)
		a.finish(true)
		if n.Load() != 0 {
			t.Fatal("invalid configuration reached TLS")
		}
	}
	for name, path := range map[string]string{
		"empty-segment": "/a//b", "trailing": "/a/", "dot": "/a/./b", "dot-dot": "/a/../b", "escape": "/a%2fb",
		"fragment": "/a#b", "query": "/a?b=c", "backslash": "/a\\b", "space": "/a b", "unicode": "/é",
	} {
		t.Run("invalid-path-"+name, func(t *testing.T) { reject(t, settings{path: path}) })
	}
	for name, server := range map[string]string{
		"port": "localhost:443", "wildcard": "*.example", "trailing-dot": "foo.example.", "underscore": "a_b.example",
		"slash": "api.example/other", "invalid-ip": "127.0.0.999", "empty-label": "api..example",
	} {
		t.Run("invalid-name-"+name, func(t *testing.T) { reject(t, settings{override: server}) })
	}
	for _, variant := range []string{"duplicate", "assigned", "unsafe", "proxy", "wrong-type", "https"} {
		t.Run("invalid-"+variant, func(t *testing.T) { reject(t, settings{variant: variant}) })
	}
	t.Run("strict-prefix", func(t *testing.T) { reject(t, settings{path: prefix, variant: "strict"}) })
	t.Run("strict-override", func(t *testing.T) { reject(t, settings{override: ip, variant: "strict"}) })
}
