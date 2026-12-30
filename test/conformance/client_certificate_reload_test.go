package conformance

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

type rotationFixture struct {
	*reconcileAPI
	dir, config string
	connections atomic.Int32
}

// Project each pair in one atomic symlink swap. An omitted file represents
// an incomplete update, never a request to keep using its previous contents.
func (a *rotationFixture) publish(t *testing.T, id testIdentity) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	dir, err := os.MkdirTemp(a.dir, "issued-")
	must(err)
	if id.chain != nil {
		must(os.WriteFile(filepath.Join(dir, "client.crt"), id.chain, 0600))
	}
	if id.key != nil {
		must(os.WriteFile(filepath.Join(dir, "client.key"), id.key, 0600))
	}
	next := filepath.Join(a.dir, "next")
	must(os.Symlink(filepath.Base(dir), next))
	must(os.Rename(next, filepath.Join(a.dir, "current")))
}

type rotationCases struct {
	first, renewed testIdentity
	issue          func(func(*x509.Certificate)) testIdentity
	start          func(*testing.T, string, string) *rotationFixture
}

func newRotationCases(t *testing.T) rotationCases {
	t.Helper()
	binary := clientBinary(t)
	server, caFlag := clientChain(t, "127.0.0.1")
	issuer := newServiceCA(t, "fixture reload issuer")
	issue := func(update func(*x509.Certificate)) testIdentity {
		return issueClientIdentity(t, issuer, serviceKey(t), "PRIVATE KEY", update)
	}
	first := issue(nil)
	renewed := issue(func(c *x509.Certificate) { c.SerialNumber = big.NewInt(200) })
	start := func(t *testing.T, command, mode string) *rotationFixture {
		t.Helper()
		home := t.TempDir()
		a := &rotationFixture{reconcileAPI: &reconcileAPI{root: people}, dir: t.TempDir()}
		a.publish(t, first)
		t.Cleanup(func() {
			if a.queueAPI == nil {
				return
			}
			for _, value := range []string{fixtureSecret, "PRIVATE KEY-----", base64.StdEncoding.EncodeToString(first.key), strings.Split(string(first.key), "\n")[1], strings.Split(string(renewed.key), "\n")[1]} {
				if bytes.Contains(a.output, []byte(value)) {
					t.Error("credential material in client output")
				}
			}
		})
		a.queueAPI = startScriptedEnv(t, binary, func(s *httptest.Server) ([]string, []string) {
			h2 := strings.Contains(command, "--http2")
			s.EnableHTTP2 = h2
			s.Config.ErrorLog = log.New(io.Discard, "", 0)
			s.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					a.connections.Add(1)
				}
			}
			s.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{server},
				ClientCAs: issuer.roots, ClientAuth: tls.VerifyClientCertIfGiven}
			handler := s.Config.Handler
			s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.PeerCertificates) == 0 || len(r.Header.Values("Authorization")) != 0 {
					t.Error("anonymous or mixed-authentication request")
				}
				if (r.ProtoMajor == 2) != h2 {
					t.Errorf("unexpected protocol %s", r.Proto)
				}
				handler.ServeHTTP(w, r)
			})
			s.StartTLS()
			save := func(dir string, c object) string {
				t.Helper()
				p := filepath.Join(dir, "config")
				body, err := json.Marshal(c)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, body, 0600); err != nil {
					t.Fatal(err)
				}
				return p
			}
			const cert, key = "current/client.crt", "current/client.key"
			origin := s.URL
			files := []string{caFlag, "--client-cert-file=" + filepath.Join(a.dir, cert), "--client-key-file=" + filepath.Join(a.dir, key)}
			switch mode {
			case "cfg-files", "cfg-list", "cfg-data", "cfg-token":
				origin = "kubeconfig"
				user := object{"client-certificate": cert, "client-key": key}
				if mode == "cfg-data" {
					user = object{"client-certificate-data": base64.StdEncoding.EncodeToString(first.chain), "client-key-data": base64.StdEncoding.EncodeToString(first.key)}
				}
				if mode == "cfg-token" {
					user = object{"token": fixtureSecret}
				}
				cfg := object{"apiVersion": "v1", "kind": "Config", "current-context": "unused",
					"contexts": []object{{"name": "take", "context": object{"cluster": "api", "user": "selected"}}, {"name": "unused", "context": object{"cluster": "api", "user": "inactive"}}},
					"clusters": []object{{"name": "api", "cluster": object{"server": s.URL, "certificate-authority": strings.TrimPrefix(caFlag, "--ca-file=")}}},
					"users":    []object{{"name": "selected", "user": user}, {"name": "inactive", "user": object{"token": fixtureSecret}}}}
				if mode == "cfg-list" {
					a.config = save(a.dir, object{"apiVersion": "v1", "kind": "Config", "users": cfg["users"]})
					delete(cfg, "users")
					files = []string{"--context=take", "--kubeconfig-list=" + save(home, cfg) + ":" + a.config}
				} else {
					a.config = save(a.dir, cfg)
					files = []string{"--context=take", "--kubeconfig=" + a.config}
				}
			case "no-files":
				files = []string{caFlag}
			case "token":
				file := filepath.Join(home, "token")
				if err := os.WriteFile(file, []byte(fixtureSecret), 0600); err != nil {
					t.Fatal(err)
				}
				files = []string{caFlag, "--token-file=" + file}
			}
			fields := strings.Fields(command)
			args := append([]string{fields[0], origin}, fields[1:]...)
			return append(args, files...), []string{"PATH=", "HOME=" + home, "KUBECONFIG=" + filepath.Join(home, "unused")}
		})
		return a
	}
	return rotationCases{first, renewed, issue, start}
}

func checkClientIdentity(t *testing.T, r request, id testIdentity) {
	t.Helper()
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 || !bytes.Equal(r.TLS.PeerCertificates[0].Raw, id.leaf) {
		t.Fatalf("unexpected client certificate for %s", r.URL)
	}
}

func TestClientCertificateReload(t *testing.T) {
	const (
		flag      = "--reload-client-certificate"
		get       = "client get " + personArgs + " --name=kai"
		discovery = "/apis/lab.example/v1"
	)
	f := newRotationCases(t)
	first, renewed, issue, start, check := f.first, f.renewed, f.issue, f.start, checkClientIdentity
	replyDiscovery := func(t *testing.T, r request, closeConn bool) {
		t.Helper()
		check(t, r, first)
		if closeConn {
			r.ResponseWriter.Header().Set("Connection", "close")
		}
		io.WriteString(r.ResponseWriter, groupDiscovery)
		close(r.done)
	}
	for name, mode := range map[string]string{
		"direct": "direct", "http2": "direct", "selected-files": "cfg-files", "merged-relative": "cfg-list",
		"default-pinned": "direct", "keep-alive": "direct",
	} {
		t.Run(name, func(t *testing.T) {
			cmd := get
			if name != "default-pinned" {
				cmd += " " + flag
			}
			if name == "http2" {
				cmd += " --http2"
			}
			a := start(t, cmd, mode)
			discover := a.expect("GET", discovery, nil)
			a.publish(t, renewed)
			// Reload only the selected pair, never re-read contexts or users.
			if a.config != "" {
				if err := os.Remove(a.config); err != nil {
					t.Fatal(err)
				}
			}
			replyDiscovery(t, discover, name != "keep-alive")
			r := a.get("kai")
			want := renewed
			if name == "default-pinned" || name == "keep-alive" && r.RemoteAddr == discover.RemoteAddr {
				want = first
			}
			if name != "keep-alive" && r.RemoteAddr == discover.RemoteAddr {
				t.Fatal("expected a fresh TLS connection")
			}
			check(t, r, want)
			r.ok(ownerRoot("kai"))
			a.finish(false)
		})
	}
	t.Run("manager-active-watch", func(t *testing.T) {
		a := start(t, "manager "+devController+sharedFlags+" "+flag, "cfg-list")
		replyDiscovery(t, a.expect("GET", discovery, nil), true)
		page := a.page("")
		check(t, page, first)
		page.ResponseWriter.Header().Set("Connection", "close")
		page.ok(personList("root"))
		w := a.watch("root")
		check(t, w, first)
		// The existing stream stays authenticated under the original pair.
		// A separate repair connection must present the replacement.
		a.publish(t, renewed)
		p := repairTarget("dev")
		w.sendEvent("ADDED", p)
		patch := a.patch("kai", "2", object{key: privateMessage})
		check(t, patch, renewed)
		patch.ok(p)
		stopManager(a.reconcileAPI, syscall.SIGTERM, w)
	})
	for mode, id := range map[string]testIdentity{
		"other-name":         issue(func(c *x509.Certificate) { c.Subject.CommonName = "different-reader" }),
		"other-organization": issue(func(c *x509.Certificate) { c.Subject.Organization = []string{"fixture", "new-group"} }),
		"expired":            issue(func(c *x509.Certificate) { c.NotAfter = time.Now().Add(-time.Minute) }),
		"missing-cert":       {key: renewed.key}, "missing-key": {chain: renewed.chain},
		"malformed-cert": {chain: []byte(fixtureSecret), key: renewed.key},
		"malformed-key":  {chain: renewed.chain, key: []byte(fixtureSecret)},
		"mismatch":       {chain: renewed.chain, key: first.key},
		"cfg-missing":    {},
	} {
		t.Run("reject-"+mode, func(t *testing.T) {
			config := "direct"
			if mode == "cfg-missing" {
				config = "cfg-list"
			}
			a := start(t, get+" "+flag, config)
			r := a.expect("GET", discovery, nil)
			a.publish(t, id)
			replyDiscovery(t, r, true)
			a.finish(true)
			if n := a.connections.Load(); n != 1 {
				t.Fatalf("invalid pair reached a new connection (%d)", n)
			}
		})
	}
	for mode, suffix := range map[string]string{"cfg-data": "", "no-files": "", "token": "", "cfg-token": "", "duplicate": " " + flag, "assigned": "=true"} {
		t.Run("invalid-"+mode, func(t *testing.T) {
			a := start(t, get+" "+flag+suffix, mode)
			a.finish(true)
			if a.connections.Load() != 0 {
				t.Fatal("invalid options reached the API")
			}
		})
	}
}
