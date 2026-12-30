package conformance

import (
	"bytes"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestKubeconfig(t *testing.T) {
	binary := clientBinary(t)
	const (
		client    = "client get " + personArgs + " --name=kai"
		discovery = "/apis/lab.example/v1"
		inline    = fixtureSecret + "inline"
	)
	// Every value, including any invalid input and the path of a never-run
	// exec plugin, is local to this test. Never inherit a default config.
	start := func(t *testing.T, command, variant string) *accountAPI {
		t.Helper()
		cert, caFlag := clientChain(t, "127.0.0.1")
		caPath := strings.TrimPrefix(caFlag, "--ca-file=")
		ca, err := os.ReadFile(caPath)
		if err != nil {
			t.Fatal(err)
		}
		dir := filepath.Dir(caPath)
		a := &accountAPI{reconcileAPI: &reconcileAPI{root: people}, dir: dir, projected: true}
		a.rotate(t)
		t.Cleanup(func() {
			if a.queueAPI != nil && bytes.Contains(a.output, []byte(fixtureSecret)) {
				t.Error("process disclosed a synthetic kubeconfig credential")
			}
		})
		a.queueAPI = startScriptedEnv(t, binary, func(s *httptest.Server) ([]string, []string) {
			s.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
			s.StartTLS()
			path := filepath.Join(dir, "fixture config")
			endpoint := "kubeconfig"
			flag := "--kubeconfig=" + path
			flags := []string{flag}
			cluster := object{"server": s.URL, "certificate-authority-data": base64.StdEncoding.EncodeToString(ca)}
			user := object{"token": inline}
			selected := object{"user": "selected", "cluster": "local", "namespace": "ignored"}
			exec := object{"command": filepath.Join(dir, "does-not-exist"), "apiVersion": "client.authentication.k8s.io/v1"}
			cfg := object{
				"apiVersion": "v1", "kind": "Config", "current-context": "dev",
				"clusters": []object{{"name": "unused", "cluster": object{"server": s.URL, "certificate-authority": "missing.pem"}}, {"name": "local", "cluster": cluster}},
				"contexts": []object{{"name": "unused", "context": object{"user": "unused", "cluster": "unused"}}, {"name": "dev", "context": selected}},
				"users":    []object{{"name": "unused", "user": object{"exec": exec}}, {"name": "selected", "user": user}},
			}
			switch variant {
			case "override":
				cfg["current-context"] = "unused"
				flags = append(flags, "--context=dev")
			case "json-files":
				delete(cluster, "certificate-authority-data")
				cluster["certificate-authority"] = "ca.pem"
				delete(user, "token")
				user["tokenFile"] = "./token"
			case "bad-kind":
				cfg["kind"] = "List"
			case "bad-version":
				cfg["apiVersion"] = "v2"
			case "missing-current":
				delete(cfg, "current-context")
			case "unknown-context":
				flags = append(flags, "--context=unknown")
			case "missing-user":
				delete(selected, "user")
			case "unknown-user":
				selected["user"] = "unknown"
			case "unknown-cluster":
				selected["cluster"] = "unknown"
			case "clusters", "contexts", "users":
				entries := cfg[variant].([]object)
				cfg[variant] = append(entries, entries[1])
			case "http":
				cluster["server"] = strings.Replace(s.URL, "https://", "http://", 1)
			case "root-slash":
				// envtest can serialize the API origin with an explicit root path.
				cluster["server"] = s.URL + "/"
			case "double-slash":
				cluster["server"] = s.URL + "//"
			case "path":
				cluster["server"] = s.URL + "/api"
			case "userinfo":
				cluster["server"] = strings.Replace(s.URL, "https://", "https://"+inline+"@", 1)
			case "proxy":
				cluster["proxy-url"] = s.URL
			case "insecure":
				cluster["insecure-skip-tls-verify"] = true
			case "server-name":
				cluster["tls-server-name"] = "127.0.0.1"
			case "missing-ca":
				delete(cluster, "certificate-authority-data")
			case "double-ca":
				cluster["certificate-authority"] = "ca.pem"
			case "bad-base64":
				cluster["certificate-authority-data"] = "invalid!"
			case "wrong-ca":
				_, other := clientChain(t, "127.0.0.1")
				delete(cluster, "certificate-authority-data")
				cluster["certificate-authority"] = strings.TrimPrefix(other, "--ca-file=")
			case "no-auth":
				delete(user, "token")
			case "double-auth":
				user["tokenFile"] = "token"
			case "token-newline":
				user["token"] = inline + "\r\nAuthorization: other"
			case "token-space":
				user["token"] = inline + " other"
			case "token-missing":
				delete(user, "token")
				user["tokenFile"] = "absent"
			case "exec":
				user["exec"] = exec
			case "auth-provider":
				delete(user, "token")
				user["auth-provider"] = object{"name": "fake"}
			case "impersonate":
				user["as"] = "dev"
			case "groups":
				user["as-groups"] = []string{"testers"}
			case "basic":
				delete(user, "token")
				user["username"] = "dev"
				user["password"] = inline
			case "client-cert":
				user["client-certificate"] = "ca.pem"
				user["client-key"] = "token"
			case "missing-flag":
				flags = nil
			case "duplicate-flag":
				flags = append(flags, flag)
			case "duplicate-context":
				flags = append(flags, "--context=dev", "--context=dev")
			case "empty-context":
				flags = append(flags, "--context=")
			case "mixed-ca":
				flags = append(flags, caFlag)
			case "mixed-token":
				flags = append(flags, "--token-file="+filepath.Join(dir, "token"))
			case "mixed-account":
				flags = append(flags, "--service-account-dir="+dir)
			case "https-config":
				endpoint = s.URL
				flags = append(flags, caFlag)
			case "https-context":
				endpoint = s.URL
				flags = []string{caFlag, "--context=dev"}
			}
			content, err := json.Marshal(cfg)
			if err != nil {
				t.Fatal(err)
			}
			// kubectl emits YAML sequences at the same indentation as
			// their parent key. Exercise relative paths and a quoted context.
			if variant == "yaml" {
				content = []byte(fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- cluster:
    certificate-authority: ca.pem
    server: %s
  name: local
contexts:
- context:
    cluster: local
    namespace: ignored
    user: selected
  name: "dev: local"
current-context: "dev: local"
users:
- name: selected
  user:
    tokenFile: ./token
`, s.URL))
			}
			switch variant {
			case "malformed":
				content = []byte("apiVersion: [")
			case "duplicate-key":
				content = bytes.Replace(content, []byte(`"kind":"Config"`), []byte(`"kind":"Config","kind":"Config"`), 1)
			case "second-document":
				content = append(content, "\n---\nkind: Config\n"...)
			case "oversized":
				content = append(content, bytes.Repeat([]byte(" "), 4<<20)...)
			}
			if err := os.WriteFile(path, content, 0600); err != nil {
				t.Fatal(err)
			}
			fields := strings.Fields(command)
			args := append([]string{fields[0], endpoint}, fields[1:]...)
			return append(args, flags...), []string{"PATH=", "HOME=" + dir, "KUBECONFIG=" + filepath.Join(dir, "ignored")}
		})
		if variant != "yaml" && variant != "json-files" {
			a.token = inline
		}
		return a
	}
	for _, format := range []string{"json", "override", "yaml", "json-files", "root-slash"} {
		t.Run("client-"+format, func(t *testing.T) {
			a := start(t, client, format)
			r := a.expect("GET", discovery, nil)
			if format == "yaml" || format == "json-files" {
				a.rotate(t)
			}
			io.WriteString(r.ResponseWriter, groupDiscovery)
			close(r.done)
			a.get("kai").ok(ownerRoot("kai"))
			a.finish(false)
		})
	}
	t.Run("reconcile", func(t *testing.T) {
		a := start(t, "reconcile "+personArgs+" --cache", "override")
		a.discover(discovery, groupDiscovery, people)
		p := personObject("kai", "1", object{"message": "from-config"}, nil)
		a.page("").ok(personList("root", p))
		a.patch("kai", "1", object{key: "from-config"}).ok(p)
		a.finish(false)
	})
	t.Run("manager-shared-watch", func(t *testing.T) {
		a := start(t, "manager "+devController+" "+ownerController+sharedFlags, "yaml")
		for range 2 {
			a.discover(discovery, groupDiscovery, people)
		}
		page := a.page("")
		a.rotate(t)
		page.ok(personList("root"))
		stream := a.watch("root")
		a.rotate(t)
		p := personObject("kai", "1", object{"message": "updated"}, nil)
		stream.sendEvent("ADDED", p)
		a.patch("kai", "1", object{key: "updated"}).ok(p)
		a.rotate(t)
		close(stream.done)
		a.watch("1").reject(403)
		a.finish(true)
	})
	t.Run("operator", func(t *testing.T) {
		a := start(t, "operator dev", "json")
		a.discover(discovery, greetingDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("roots"))
		a.finish(false)
	})
	t.Run("rotated-invalid", func(t *testing.T) {
		a := start(t, client, "yaml")
		r := a.expect("GET", discovery, nil)
		a.issue(t, fixtureSecret+"bad\r\nOther: test")
		io.WriteString(r.ResponseWriter, groupDiscovery)
		close(r.done)
		a.finish(true)
	})
	for _, problem := range []string{
		"bad-kind", "bad-version", "missing-current", "unknown-context", "missing-user", "unknown-user", "unknown-cluster", "clusters", "contexts", "users",
		"http", "path", "double-slash", "userinfo", "proxy", "insecure", "server-name", "missing-ca", "double-ca", "bad-base64", "wrong-ca",
		"no-auth", "double-auth", "token-newline", "token-space", "token-missing", "exec", "auth-provider", "impersonate", "groups", "basic", "client-cert",
		"missing-flag", "duplicate-flag", "duplicate-context", "empty-context", "mixed-ca", "mixed-token", "mixed-account", "https-config", "https-context",
		"malformed", "duplicate-key", "second-document", "oversized",
	} {
		t.Run("invalid-"+problem, func(t *testing.T) { start(t, client, problem).finish(true) })
	}
}
