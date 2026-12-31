package conformance

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
)

// Both the operator and its requested reader identity belong solely to this
// disposable TLS fixture. No ambient credentials, plugins or API are needed.
func TestKubeconfigImpersonation(t *testing.T) {
	binary := clientBinary(t)
	const (
		option    = "--kubeconfig-impersonation"
		named     = "client get " + personArgs + " --name=kai"
		discovery = "/apis/lab.example/v1"
		operator  = fixtureSecret + "operator"
		reader    = "test-reader"
		uid       = "test-reader-uid"
		workspace = "fixture workspace"
	)
	type headers = map[string][]string
	type scenario struct {
		fields  object
		want    headers
		variant string
		h2      bool
	}
	// Compare every field value in wire order for that name. HTTP/2
	// lowercases names, including the hex digits in client-go's escapes.
	full := scenario{
		fields: object{
			"as": reader, "as-uid": uid,
			"as-groups": []string{"test-readers", "fixture,group", "test-readers"},
			"as-user-extra": object{
				"example.com/project":   []string{"east", workspace, "east"},
				"example.com%2fproject": []string{"literal"},
				"a b%":                  []string{"100%"},
			},
		},
		want: headers{
			"impersonate-user": {reader}, "impersonate-uid": {uid},
			"impersonate-group":                         {"test-readers", "fixture,group", "test-readers"},
			"impersonate-extra-example.com%2fproject":   {"east", workspace, "east"},
			"impersonate-extra-example.com%252fproject": {"literal"},
			"impersonate-extra-a%20b%25":                {"100%"},
		},
	}
	start := func(t *testing.T, command string, tc scenario) *reconcileAPI {
		t.Helper()
		home := t.TempDir()
		a := &reconcileAPI{root: people}
		var connections atomic.Int32
		var tunnel *tunnelProxy
		// Run after the command and the loopback fixtures have joined.
		t.Cleanup(func() {
			if a.queueAPI == nil {
				return
			}
			for _, value := range []string{fixtureSecret, reader, workspace, "test-readers", "example.com/project", "fixture-no-plugin", "PRIVATE KEY"} {
				if bytes.Contains(a.output, []byte(value)) {
					t.Error("disclosed kubeconfig identity, credential or plugin detail")
					break
				}
			}
			if tc.want == nil && tc.variant != "wrong-ca" && connections.Load() != 0 {
				t.Error("invalid identity configuration connected before validation")
			}
			if tc.variant == "wrong-ca" && connections.Load() == 0 {
				t.Error("untrusted CA case did not attempt TLS")
			}
			if tunnel != nil && tunnel.calls.Load() == 0 {
				t.Error("request bypassed the selected proxy")
			}
		})
		a.queueAPI = startScriptedEnv(t, binary, func(s *httptest.Server) ([]string, []string) {
			write := func(name string, body []byte) string {
				t.Helper()
				path := filepath.Join(home, name)
				if err := os.WriteFile(path, body, 0600); err != nil {
					t.Fatal(err)
				}
				return path
			}
			leaf, ca := clientChain(t, "127.0.0.1")
			s.Config.ErrorLog = log.New(io.Discard, "", 0)
			s.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					connections.Add(1)
				}
			}
			s.EnableHTTP2 = tc.h2
			s.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{leaf}}
			user := object{"token": operator}
			plugin := object{"command": filepath.Join(home, "fixture-no-plugin"), "apiVersion": "client.authentication.k8s.io/v1"}
			var id testIdentity
			switch tc.variant {
			case "mtls":
				issuer := newServiceCA(t, "operator")
				id = issueClientIdentity(t, issuer, serviceKey(t), "PRIVATE KEY", nil)
				s.TLS.ClientCAs = issuer.roots
				s.TLS.ClientAuth = tls.RequireAndVerifyClientCert
				write("cert.pem", id.chain)
				write("key.pem", id.key)
				user = object{"client-certificate": "cert.pem", "client-key": "key.pem"}
			case "token-file":
				write("token", []byte(operator+"\n"))
				user = object{"tokenFile": "token"}
			case "no-credential":
				user = object{}
			case "plugin":
				user["exec"] = plugin
			case "wrong-ca":
				_, ca = clientChain(t, "127.0.0.1")
			}
			for k, v := range tc.fields {
				user[k] = v
			}
			next := s.Config.Handler
			s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.TLS == nil || r.TLS.Version != tls.VersionTLS13 || r.Host != s.Listener.Addr().String() ||
					tc.h2 && (r.Proto != "HTTP/2.0" || r.TLS.NegotiatedProtocol != "h2") || !tc.h2 && r.Proto != "HTTP/1.1" {
					t.Error("incorrect origin TLS or HTTP protocol")
				}
				auth := r.Header.Values("Authorization")
				if tc.variant == "mtls" {
					if len(auth) != 0 || r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || !bytes.Equal(r.TLS.PeerCertificates[0].Raw, id.leaf) {
						t.Error("wrong authenticated client certificate")
					}
				} else if len(auth) != 1 || auth[0] != "Bearer "+operator {
					t.Error("wrong operator credential")
				}
				got := headers{}
				for key, values := range r.Header {
					k := strings.ToLower(key)
					if strings.HasPrefix(k, "impersonate-") {
						got[k] = append(got[k], values...)
					}
				}
				if !reflect.DeepEqual(got, tc.want) {
					t.Error("unexpected identity headers or repeated-value order")
				}
				next.ServeHTTP(w, r)
			})
			s.StartTLS()
			cluster := object{"server": s.URL, "certificate-authority": strings.TrimPrefix(ca, "--ca-file=")}
			spare := object{"as": 123, "as-user-extra": false, "exec": plugin}
			cfg := object{
				"apiVersion": "v1", "kind": "Config", "current-context": "dev",
				"clusters": []object{{"name": "local", "cluster": cluster}},
				"contexts": []object{{"name": "dev", "context": object{"cluster": "local", "user": "operator"}}, {"name": "other", "context": object{"cluster": "local", "user": "unused"}}},
				"users":    []object{{"name": "operator", "user": user}, {"name": "unused", "user": spare}},
			}
			flags := []string{option}
			endpoint := "kubeconfig"
			switch tc.variant {
			case "disabled":
				flags = nil
			case "valued":
				flags = []string{option + "=true"}
			case "duplicate":
				flags = append(flags, option)
			case "override":
				cfg["current-context"] = "other"
				flags = append(flags, "--context=dev")
			case "proxy":
				origin := s.Listener.Addr().String()
				// The strict CONNECT fixture permits Host only. Check the
				// complete operator and reader fields again inside TLS.
				tunnel = newTunnelProxy(t, origin, "http://", origin, "HTTP/1.1 200 OK\r\n\r\n", "", true, nil)
				cluster["proxy-url"] = tunnel.endpoint
				flags = append(flags, "--kubeconfig-proxy")
			}
			if tc.h2 {
				flags = append(flags, "--http2")
			}
			config := func(name string, v object) string {
				t.Helper()
				b, err := json.Marshal(v)
				if err != nil {
					t.Fatal(err)
				}
				if tc.variant == "duplicate-key" {
					b = bytes.Replace(b, []byte(`"as":"test-reader"`), []byte(`"as":"test-reader","as":"test-reader"`), 1)
				}
				return write(name, b)
			}
			switch tc.variant {
			case "yaml":
				// Ordered, indentless sequences under the selected user,
				// including quoted one-byte values that look numeric.
				data := fmt.Sprintf(`apiVersion: v1
kind: Config
current-context: dev
contexts:
- name: dev
  context:
    cluster: local
    user: operator
clusters:
- name: local
  cluster:
    server: %s
    certificate-authority: %q
users:
- name: operator
  user:
    token: %s
    as: r
    as-uid: "1"
    as-groups:
    - g
    - h
    as-user-extra:
      k:
      - "0"
      - v
`, s.URL, cluster["certificate-authority"], operator)
				flags = append(flags, "--kubeconfig="+write("fixture.yaml", []byte(data)))
			case "list", "incomplete-winner":
				// Whole named users are first-wins. A later user cannot
				// contribute a missing identity to an earlier definition.
				selected := object{"apiVersion": "v1", "kind": "Config", "users": cfg["users"]}
				delete(cfg, "users")
				later := spare
				if tc.variant == "incomplete-winner" {
					later = object{"token": operator, "as": reader}
				}
				shadow := object{"apiVersion": "v1", "kind": "Config", "users": []object{{"name": "operator", "user": later}}}
				paths := []string{config("main", cfg), config("users", selected), config("other", shadow)}
				flags = append(flags, "--kubeconfig-list="+strings.Join(paths, string(os.PathListSeparator)))
			case "direct":
				endpoint = s.URL
				flags = append(flags, ca, "--token-file="+write("token", []byte(operator)))
			case "missing-path":
			default:
				flags = append(flags, "--kubeconfig="+config("fixture", cfg))
			}
			cmd := strings.Fields(command)
			args := append([]string{cmd[0], endpoint}, cmd[1:]...)
			return append(args, flags...), []string{"PATH=", "HOME=" + home, "KUBECONFIG=" + filepath.Join(home, "unused")}
		})
		return a
	}
	read := func(t *testing.T, tc scenario) {
		t.Helper()
		a := start(t, named, tc)
		a.discover(discovery, groupDiscovery, people)
		row := ownerRoot("kai")
		a.get("kai").ok(row)
		a.finish(false)
		want, _ := json.Marshal(row)
		checkClientJSON(t, a.output, string(want))
	}
	for _, protocol := range []string{"http1", "http2"} {
		tc := full
		tc.h2 = protocol == "http2"
		t.Run(protocol+"-read", func(t *testing.T) { read(t, tc) })
		t.Run(protocol+"-forbidden", func(t *testing.T) {
			a := start(t, named+" --status-json --api-max-retries=2", tc)
			a.discover(discovery, groupDiscovery, people)
			r := a.get("kai")
			r.ResponseWriter.Header().Set("Retry-After", "0")
			e := exchange{}.reject(403)
			e.response["message"] = "access denied"
			r.reply(e)
			a.finish(true)
			want, _ := json.Marshal(e.response)
			checkClientJSON(t, a.output, string(want))
		})
		t.Run(protocol+"-manager-reconnect", func(t *testing.T) {
			a := start(t, "manager "+devController+sharedFlags+" --api-watch-retries=2", tc)
			a.discover(discovery, groupDiscovery, people)
			a.page("").ok(personList("start"))
			w := a.watch("start")
			w.sendEvent("ADDED", repairTarget("dev"))
			a.patch("kai", "2", object{key: privateMessage}).ok(repairTarget("dev"))
			w.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"resourceVersion": "resumed"}})
			close(w.done)
			next := a.watch("resumed")
			next.ResponseWriter.Header().Set("Retry-After", "0")
			next.reject(403)
			a.finish(true)
		})
	}
	for _, variant := range []string{"token-file", "mtls", "proxy", "override", "list"} {
		t.Run(variant, func(t *testing.T) {
			tc := full
			tc.variant = variant
			tc.h2 = variant == "proxy" || variant == "mtls"
			read(t, tc)
		})
	}
	t.Run("unchanged", func(t *testing.T) { read(t, scenario{variant: "disabled", want: headers{}}) })
	t.Run("reader-only", func(t *testing.T) {
		read(t, scenario{fields: object{"as": reader}, want: headers{"impersonate-user": {reader}}})
	})
	t.Run("yaml-minimum-lengths", func(t *testing.T) {
		read(t, scenario{variant: "yaml", want: headers{
			"impersonate-user": {"r"}, "impersonate-uid": {"1"},
			"impersonate-group": {"g", "h"}, "impersonate-extra-k": {"0", "v"},
		}})
	})
	t.Run("individual-limits", func(t *testing.T) {
		id := reader + strings.Repeat("x", 256-len(reader))
		number := strings.Repeat("0", 256)
		extra := object{}
		want := headers{"impersonate-user": {id}, "impersonate-uid": {number}}
		for i := range 16 {
			key := fmt.Sprintf("%02d", i) + strings.Repeat("k", 126)
			values := []string{"a", "b"}
			if i == 0 {
				values[0] = strings.Repeat("v", 256)
			}
			extra[key] = values
			want["impersonate-extra-"+key] = values
		}
		read(t, scenario{fields: object{"as": id, "as-uid": number, "as-user-extra": extra}, want: want})
	})
	// Count the emitted header bytes, including the percent-encoded key,
	// separators and line endings, identically under both protocols.
	for _, n := range []int{8192, 8193} {
		for _, h2 := range []bool{false, true} {
			t.Run(fmt.Sprintf("bytes-%d-http2-%t", n, h2), func(t *testing.T) {
				const overhead = len("Impersonate-User: "+reader+"\r\n") + 32*len("Impersonate-Group: \r\n") + len("Impersonate-Extra-abc%2F%25: v\r\n")
				groups := make([]string, 32)
				remaining := n - overhead
				for i := range groups {
					size := remaining / (len(groups) - i)
					groups[i] = strings.Repeat("g", size)
					remaining -= size
				}
				tc := scenario{fields: object{"as": reader, "as-groups": groups, "as-user-extra": object{"abc/%": []string{"v"}}}, h2: h2}
				if n > 8192 {
					start(t, named, tc).finish(true)
					return
				}
				tc.want = headers{"impersonate-user": {reader}, "impersonate-group": groups, "impersonate-extra-abc%2f%25": {"v"}}
				read(t, tc)
			})
		}
	}
	for _, variant := range []string{"disabled", "duplicate", "valued", "direct", "missing-path", "plugin", "no-credential", "wrong-ca", "duplicate-key", "incomplete-winner"} {
		t.Run("reject-"+variant, func(t *testing.T) {
			tc := scenario{variant: variant, fields: full.fields}
			if variant == "incomplete-winner" {
				tc.fields = object{"as-groups": []string{"test-readers"}}
			}
			start(t, named, tc).finish(true)
		})
	}
	for _, key := range []string{"as-uid", "as-groups", "as-user-extra"} {
		for _, variant := range []string{"enabled", "disabled"} {
			t.Run("reject-"+variant+"-only-"+key, func(t *testing.T) {
				start(t, named, scenario{variant: variant, fields: object{key: full.fields[key]}}).finish(true)
			})
		}
	}
	reject := func(name string, fields object) {
		t.Run("invalid-"+name, func(t *testing.T) { start(t, named, scenario{fields: fields}).finish(true) })
	}
	reject("absent", nil)
	for _, key := range []string{"as", "as-uid"} {
		for name, value := range map[string]any{
			"empty": "", "null": nil, "number": 123, "leading-space": " " + reader, "trailing-space": reader + " ",
			"newline": reader + "\r\nX-Test: value", "non-ascii": "café", "too-long": strings.Repeat("x", 257),
		} {
			fields := object{"as": reader}
			fields[key] = value
			reject(key+"-"+name, fields)
		}
	}
	many := strings.Split(strings.Repeat("g,", 32)+"g", ",")
	for name, value := range map[string]any{
		"empty": []string{}, "null": nil, "scalar": "test-readers", "number": []any{42},
		"empty-member": []string{"ok", ""}, "too-many": many, "too-long": []string{strings.Repeat("g", 257)},
		"tab": []string{"a\tb"}, "control": []string{"a\x7fb"}, "whitespace": []string{" g"},
	} {
		reject("groups-"+name, object{"as": reader, "as-groups": value})
	}
	keys := object{}
	for i := range 17 {
		keys[fmt.Sprintf("key-%d", i)] = []string{"x"}
	}
	for name, value := range map[string]any{
		"empty": object{}, "null": nil, "array": []string{"x"}, "scalar": object{"x": "x"},
		"empty-list": object{"x": []string{}}, "empty-member": object{"x": []string{"yes", ""}},
		"number": object{"x": []any{12}}, "newline": object{"x": []string{"a\nb"}},
		"space": object{"x": []string{"data "}}, "long-value": object{"x": []string{strings.Repeat("v", 257)}},
		"too-many-keys": keys, "too-many-values": object{"a": many[:16], "b": many[16:]},
	} {
		reject("extra-"+name, object{"as": reader, "as-user-extra": value})
	}
	for name, key := range map[string]string{
		"empty": "", "uppercase": "example.com/Project", "too-long": strings.Repeat("a", 129), "non-ascii": "é",
		"leading-space": " x", "trailing-space": "x ", "tab": "x\ty", "newline": "x\r\n", "nul": "x\x00",
	} {
		reject("extra-key-"+name, object{"as": reader, "as-user-extra": object{key: []string{"ok"}}})
	}
}
