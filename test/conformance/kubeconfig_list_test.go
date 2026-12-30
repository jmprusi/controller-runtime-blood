package conformance

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestKubeconfigList(t *testing.T) {
	binary := clientBinary(t)
	const (
		client    = "client get " + personArgs + " --name=kai"
		discovery = "/apis/lab.example/v1"
		inline    = fixtureSecret + "inline"
		option    = "--kubeconfig-list="
	)
	start := func(t *testing.T, command, variant string) *accountAPI {
		t.Helper()
		cert, caFlag := clientChain(t, "127.0.0.1")
		caPath := strings.TrimPrefix(caFlag, "--ca-file=")
		home := t.TempDir()
		a := &accountAPI{reconcileAPI: &reconcileAPI{root: people}, dir: t.TempDir(), projected: true}
		a.rotate(t)
		t.Cleanup(func() {
			if a.queueAPI != nil && bytes.Contains(a.output, []byte(fixtureSecret)) {
				t.Error("process disclosed a synthetic credential")
			}
		})
		a.queueAPI = startScriptedEnv(t, binary, func(s *httptest.Server) ([]string, []string) {
			s.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
			s.StartTLS()
			write := func(dir, name string, v any) string {
				t.Helper()
				path := filepath.Join(dir, name)
				body, raw := v.([]byte)
				if !raw {
					b, err := json.Marshal(v)
					if err != nil {
						t.Fatal(err)
					}
					body = b
				}
				if err := os.WriteFile(path, body, 0600); err != nil {
					t.Fatal(err)
				}
				return path
			}
			cfg := func() object { return object{"apiVersion": "v1", "kind": "Config"} }
			named := func(name, key string, v object) object { return object{"name": name, key: v} }
			context, cluster, user := object{"cluster": "api", "user": "selected", "namespace": "ignored"}, object{"server": s.URL, "certificate-authority": "./ca.pem"}, object{"tokenFile": "token"}
			main, clusters, users, last := cfg(), cfg(), cfg(), cfg()
			main["current-context"] = "dev"
			main["contexts"] = []object{named("dev", "context", context)}
			clusters["clusters"] = []object{named("api", "cluster", cluster)}
			users["users"] = []object{named("selected", "user", user)}
			// A later context references an independent credential. For the
			// names already defined, its unusable fields must never leak in.
			last["current-context"] = "other"
			last["contexts"] = []object{named("dev", "context", object{"cluster": "missing", "user": "missing"}), named("other", "context", object{"cluster": "api", "user": "alternate"})}
			last["clusters"] = []object{named("api", "cluster", object{"server": s.URL, "insecure-skip-tls-verify": true})}
			inactive := object{"exec": object{"command": filepath.Join(home, "never-run")}}
			last["users"] = []object{named("selected", "user", inactive), named("alternate", "user", object{"token": inline})}
			// Even a complete ambient config is not a fallback for a broken
			// explicit list. All paths and credentials belong to this fixture.
			single := cfg()
			single["current-context"] = "dev"
			single["contexts"] = main["contexts"]
			single["clusters"] = []object{named("api", "cluster", object{"server": s.URL, "certificate-authority": caPath})}
			single["users"] = []object{named("selected", "user", object{"token": inline})}
			ambient := write(home, "ambient", single)
			var flags []string
			endpoint := "kubeconfig"
			switch variant {
			case "override":
				flags = append(flags, "--context=other")
				a.token = inline
			case "deferred":
				main["current-context"] = ""
				clusters["current-context"] = "dev"
				main["users"] = nil
				clusters["contexts"] = nil
			case "unknown-context":
				flags = append(flags, "--context=unknown")
			case "missing-current":
				delete(main, "current-context")
				delete(last, "current-context")
			case "duplicate-user":
				users["users"] = []object{named("selected", "user", user), named("selected", "user", user)}
			case "duplicate-shadowed":
				last["users"] = []object{named("selected", "user", user), named("selected", "user", user)}
			case "missing-user":
				delete(context, "user")
			case "shadowed-context", "shadowed-cluster", "shadowed-user":
				// Do not fill an incomplete first definition with later fields.
				last["contexts"].([]object)[0]["context"] = object{"cluster": "api", "user": "selected"}
				last["clusters"].([]object)[0]["cluster"] = object{"server": s.URL, "certificate-authority": caPath}
				last["users"].([]object)[0]["user"] = object{"token": inline}
				switch variant {
				case "shadowed-context":
					delete(context, "cluster")
				case "shadowed-cluster":
					delete(cluster, "certificate-authority")
				case "shadowed-user":
					delete(user, "tokenFile")
				}
			case "mixed-auth":
				user["token"] = inline
			case "unsupported-exec":
				user["exec"] = inactive["exec"]
			case "insecure":
				cluster["insecure-skip-tls-verify"] = true
			case "kind":
				last["kind"] = "List"
			case "mixed-flag":
				flags = append(flags, "--kubeconfig="+ambient)
			case "mixed-token":
				flags = append(flags, "--token-file="+filepath.Join(a.dir, "token"))
			case "mixed-ca":
				flags = append(flags, caFlag)
			case "mixed-account":
				flags = append(flags, "--service-account-dir="+home)
			case "https":
				endpoint = s.URL
				flags = append(flags, caFlag)
			}
			var auth any = users
			if variant == "yaml" {
				auth = []byte("apiVersion: v1\nkind: Config\nusers:\n- name: selected\n  user:\n    tokenFile: token\n")
			}
			paths := []string{write(home, "current context", main), write(filepath.Dir(caPath), "cluster", clusters), write(a.dir, "auth", auth), write(home, "overlap", last)}
			switch variant {
			case "one":
				paths = []string{ambient}
				a.token = inline
			case "sixteen", "seventeen":
				limit := 16
				if variant == "seventeen" {
					limit++
				}
				for len(paths) < limit {
					paths = append(paths, write(home, fmt.Sprint(len(paths)), cfg()))
				}
			case "missing":
				paths = append(paths, filepath.Join(home, "missing"))
			case "malformed":
				paths = append(paths, write(home, "broken", []byte("apiVersion: [")))
			case "oversized":
				large := append([]byte(`{"apiVersion":"v1","kind":"Config"}`), bytes.Repeat([]byte(" "), 4<<20)...)
				paths = append(paths, write(home, "oversized", large))
			case "leading":
				paths = append([]string{""}, paths...)
			case "trailing":
				paths = append(paths, "")
			case "middle":
				paths = append(paths, "", ambient)
			case "empty":
				paths = nil
			case "no-ambient":
				paths = paths[:2]
			case "duplicate-flag":
				flags = append(flags, option+ambient)
			}
			args := strings.Fields(command)
			argv := append([]string{args[0], endpoint}, args[1:]...)
			argv = append(argv, option+strings.Join(paths, ":"))
			return append(argv, flags...), []string{"PATH=", "HOME=" + home, "KUBECONFIG=" + ambient}
		})
		return a
	}
	for _, variant := range []string{"split", "yaml", "override", "deferred", "one", "sixteen"} {
		t.Run(variant, func(t *testing.T) {
			a := start(t, client, variant)
			d := a.expect("GET", discovery, nil)
			if a.token != inline {
				a.rotate(t)
			}
			io.WriteString(d.ResponseWriter, groupDiscovery)
			close(d.done)
			a.get("kai").ok(ownerRoot("kai"))
			a.finish(false)
		})
	}
	t.Run("manager", func(t *testing.T) {
		a := start(t, "manager "+devController+" --cache", "split")
		a.discover(discovery, groupDiscovery, people)
		p := personObject("kai", "1", object{"message": "updated"}, nil)
		page := a.page("")
		a.rotate(t)
		page.ok(personList("root", p))
		a.patch("kai", "1", object{key: "updated"}).ok(p)
		a.finish(false)
	})
	for _, variant := range []string{
		"unknown-context", "missing-current", "duplicate-user", "duplicate-shadowed", "missing-user", "shadowed-context", "shadowed-cluster", "shadowed-user",
		"mixed-auth", "unsupported-exec", "insecure", "kind", "mixed-flag", "mixed-token", "mixed-ca", "mixed-account", "https", "seventeen", "missing", "malformed", "oversized", "leading", "trailing", "middle", "empty", "no-ambient", "duplicate-flag",
	} {
		t.Run("invalid-"+variant, func(t *testing.T) { start(t, client, variant).finish(true) })
	}
}
