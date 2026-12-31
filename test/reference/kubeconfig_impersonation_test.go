package main

import (
	"bytes"
	"crypto/tls"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

const testSubject = `as: "local reader", as-uid: "uid:1", as-groups: ["team a", team, team], as-user-extra: {"scope/path% x": [one, two], "safe+key": [first]}`

func subjectDocument(s *httptest.Server, user string) []byte {
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw})
	return []byte(fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: c
  cluster: {server: %q, certificate-authority-data: %q}
contexts:
- name: picked
  context: {cluster: c, user: synthetic}
current-context: picked
users:
- name: synthetic
  user: {%s}
`, s.URL, base64.StdEncoding.EncodeToString(ca), user))
}

func TestKubeconfigImpersonationUpstream(t *testing.T) {
	for _, h2 := range []bool{false, true} {
		t.Run(fmt.Sprintf("http2=%t", h2), func(t *testing.T) {
			seen := make(chan http.Header, 4)
			s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if (r.ProtoMajor == 2) != h2 || r.Header.Get("Authorization") != "Bearer fixture" {
					t.Error("unexpected protocol or lost authentication")
				}
				headers := http.Header{}
				for k, v := range r.Header {
					if strings.HasPrefix(k, "Impersonate-") {
						headers[k] = slices.Clone(v)
					}
				}
				seen <- headers
				io.WriteString(w, "{}")
			}))
			s.EnableHTTP2 = h2
			s.StartTLS()
			defer s.Close()
			raw := subjectDocument(s, "token: fixture, "+testSubject)
			// Resolve just this in-memory fixture, with no default path, env proxy,
			// plugins, ambient authentication or cluster lookup.
			parsed, err := clientcmd.Load(raw)
			if err != nil {
				t.Fatal(err)
			}
			upstream, err := clientcmd.NewNonInteractiveClientConfig(*parsed, "picked", &clientcmd.ConfigOverrides{}, nil).ClientConfig()
			if err != nil {
				t.Fatal(err)
			}
			upstream.Proxy = func(*http.Request) (*url.URL, error) { return nil, nil }
			client, err := rest.HTTPClientFor(upstream)
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseIdleConnections()
			res, err := client.Get(s.URL)
			if err != nil {
				t.Fatal(err)
			}
			res.Body.Close()
			want := <-seen
			if want.Get("Impersonate-User") != "local reader" || want.Get("Impersonate-Uid") != "uid:1" ||
				!slices.Equal(want.Values("Impersonate-Group"), []string{"team a", "team", "team"}) ||
				!slices.Equal(want.Values("Impersonate-Extra-Scope%2Fpath%25%20x"), []string{"one", "two"}) ||
				want.Get("Impersonate-Extra-Safe+key") != "first" {
				t.Fatal("unexpected pinned client-go headers")
			}
			cfg, err := (Kubeconfig{Impersonation: true}).parse(raw)
			if err != nil {
				t.Fatal(err)
			}
			var serialized bytes.Buffer
			if err := want.Write(&serialized); err != nil || serialized.Len() != subjectWireBytes(cfg.subject.spec) {
				t.Fatal("impersonation header budget differs from actual client-go serialization")
			}
			cfg.http2 = h2
			api, err := newConfiguredClient(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer api.http.CloseIdleConnections()
			if _, err := api.call(t.Context(), "GET", "/api/v1", "", nil, nil); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(<-seen, want) {
				t.Fatal("API request identity changed")
			}
			follow := podLogHTTPClient(api.http, true)
			defer follow.CloseIdleConnections()
			res, err = follow.Get(s.URL)
			if err != nil {
				t.Fatal(err)
			}
			res.Body.Close()
			if !reflect.DeepEqual(<-seen, want) {
				t.Fatal("log stream identity changed")
			}
		})
	}
}

func TestKubeconfigImpersonationIsolation(t *testing.T) {
	s := httptest.NewTLSServer(nil)
	defer s.Close()
	key := func(fields string) sourceKey {
		t.Helper()
		user := "token: fixture"
		if fields != "" {
			user += ", " + fields
		}
		cfg, err := (Kubeconfig{Impersonation: fields != ""}).parse(subjectDocument(s, user))
		if err != nil {
			t.Fatal(err)
		}
		api, err := newConfiguredClient(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer api.http.CloseIdleConnections()
		return (Manager{}).keyFor(&Binding{api: api, resource: readerResource}, 0)
	}
	first := key(testSubject)
	same := key(strings.Replace(testSubject, `"scope/path% x": [one, two], "safe+key": [first]`, `"safe+key": [first], "scope/path% x": [one, two]`, 1))
	if first != same {
		t.Fatal("equivalent maps did not share")
	}
	for _, other := range []string{"", strings.Replace(testSubject, "reader", "writer", 1), strings.Replace(testSubject, "uid:1", "uid:2", 1), strings.Replace(testSubject, "team, team", "team", 1), strings.Replace(testSubject, "one, two", "two, one", 1), strings.Replace(testSubject, "/path", "%2fpath", 1)} {
		next := key(other)
		d := newDynamicRegistry(t.Context(), []sourceKey{first, next}, nil)
		if first == next || d.key(0, dynamicResource) == d.key(1, dynamicResource) {
			t.Fatal("different subjects shared a physical feed")
		}
	}
	d, r, root := dynamicFixture(t)
	target := Resource{"v1", "Node", ""}
	d.options[0] = map[Resource]watchSource{target: {dynamic: true, cluster: true, bypass: true}}
	api := subresourceClient(nil)
	d.workers[0], d.keys[0].endpoint, d.keys[0].subjectIdentity = api.api.discovered, api.api.base, first.subjectIdentity
	if _, _, err := r.ReadThrough(t.Context(), api, target, "", "host", root); err == nil {
		t.Fatal("cache bypass accepted a different caller")
	}
}

func TestKubeconfigImpersonationCertificateWatch(t *testing.T) {
	dir := t.TempDir()
	cert, key := filepath.Join(dir, "cert"), filepath.Join(dir, "key")
	certificateFixture(t, cert, key)("team")
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.TLS.PeerCertificates) != 1 || r.Header.Get("Impersonate-User") != "local reader" || r.Header.Get("Authorization") != "" {
			t.Error("wrong credential on managed watch")
		}
		io.WriteString(w, "{}")
	}))
	s.TLS = &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAnyClientCert}
	s.StartTLS()
	defer s.Close()
	cfgPath := filepath.Join(dir, "local")
	if err := os.WriteFile(cfgPath, subjectDocument(s, "client-certificate: cert, client-key: key, "+testSubject), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := (RunOptions{ReloadClientCertificate: true, ClientCertificateRefresh: 100 * time.Millisecond, Kubeconfig: Kubeconfig{Path: cfgPath, Impersonation: true}}).connection("kubeconfig")
	if err != nil {
		t.Fatal(err)
	}
	api, err := newConfiguredClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer api.http.CloseIdleConnections()
	if err := api.watchAttempt(t.Context(), "/watch", "application/json", func(r io.Reader) error { _, err := io.Copy(io.Discard, r); return err }); err != nil {
		t.Fatal(err)
	}
}

func TestKubeconfigImpersonationRequiresExplicitGrant(t *testing.T) {
	doc := []byte(strings.Replace(configFixture, "token: fixture-opaque", "token: fixture-opaque, "+testSubject, 1))
	var k kubeSources
	if err := k.add("local", doc); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if _, err := k.selectContext(Kubeconfig{Context: "two", Impersonation: true}); err != nil {
			t.Fatal(err)
		}
		if _, err := k.selectContext(Kubeconfig{Context: "two"}); err != errKubeconfig {
			t.Fatalf("ungranted identity on pass %d", i)
		}
		if _, err := k.selectContext(Kubeconfig{Context: "one", Impersonation: true}); err != errKubeconfig {
			t.Fatal("identity inherited from unselected user")
		}
		if cfg, err := k.selectContext(Kubeconfig{Context: "one"}); err != nil || cfg.subject != nil {
			t.Fatal("unused impersonation field affected normal selection")
		}
	}
	if _, err := connectionFor("8443", "", "", Kubeconfig{Impersonation: true}); err == nil {
		t.Fatal("enabled without kubeconfig")
	}
	if _, err := newConfiguredClient(connectionConfig{endpoint: "8443", subject: &kubeSubject{}}); err == nil {
		t.Fatal("accepted impersonation without verified HTTPS")
	}
}
