package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"mime"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
)

const (
	warningRoot       = "/api/v1"
	warningCollection = warningRoot + "/namespaces/dev/configmaps"
	warningObject     = warningCollection + "/demo"
	warningIdentity   = `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"demo","namespace":"dev","uid":"uid-1","resourceVersion":"4"}}`
	warningStatus     = `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","code":403}`
	warningBusy       = `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"TooManyRequests","code":429}`
	warningToken      = "synthetic-loopback-token"
)

type observedWarning struct {
	Code  int    `json:"code"`
	Agent string `json:"agent"`
	Text  string `json:"text"`
}
type warningRecorder struct{ got []observedWarning }

func (w *warningRecorder) HandleWarningHeaderWithContext(_ context.Context, code int, agent, text string) {
	w.got = append(w.got, observedWarning{code, agent, text})
}

type warningsRunner func(context.Context, string, []byte, bool, []observedWarning) error

// Use a real short-lived loopback root and leaf on both sides. The
// httptest convenience certificate is itself an unchained trust anchor.
func warningTLS(t *testing.T, s *httptest.Server) []byte {
	t.Helper()
	rootKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	root := &x509.Certificate{Subject: pkix.Name{CommonName: "warnings fixture CA"}, SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign}
	ca, err := x509.CreateCertificate(rand.Reader, root, root, rootKey.Public(), rootKey)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{Subject: pkix.Name{CommonName: "warnings fixture"}, SerialNumber: big.NewInt(2), NotBefore: root.NotBefore, NotAfter: root.NotAfter, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	cert, err := x509.CreateCertificate(rand.Reader, leaf, root, key.Public(), rootKey)
	if err != nil {
		t.Fatal(err)
	}
	s.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{{Certificate: [][]byte{cert}, PrivateKey: key}}}
	s.StartTLS()
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca})
}

// Legacy RFC 2616 servers may still use RFC 2047 words in warn-text.
// Include invalid fields and ordinary neighbors on the same connection.
// Neither obs-text controls nor invalid decoded UTF-8 may reach the inbox.
func legacyWarningFields() ([]string, []observedWarning) {
	fields := []string{
		`299 - "=?utf-8?Q?legacy=2C_text?="`,
		`299 - "=?UTF-8?b?4piD?=", 199 edge "=?iSo-8859-1?q?caf=e9?=   =?US-ASCII?B?IQ==?="`,
		`299 - "plain=?UTF-8?q?=C3=A9?=tail", 299 - "=?UTF-8?Q?=C3?= =?utf-8?B?qQ==?="`,
		`299 - "=?us-ascii?Q?Hi=FF?="`,
		`299 - "=?utf-8?B?invalid?=", 299 - "=?utf-8?Q?=GG?= =?utf-8?B?b2s=?="`,
		`299 - "=?utf-8?Q?kept_literal?= =?unknown?B?eA==?="`,
		`299 - "=?utf-8?Q?bad=0Atext?=", 299 - "discarded"`,
		`299 - "=?iso-8859-1?B?hQ==?="`,
		`299 - "=?utf-8?B?/w==?="`,
		`299 - "=?utf-8?B?AA==?="`,
		`299 - "=?utf-8?Q?ok?= x =?utf-8?Q?end?="`,
		`299 - "=?utf-8?Q?=22quoted=22=2C=5C?=" "Tue, 02 Jan 2001 00:00:00 GMT"`,
	}
	want := []observedWarning{
		{299, "-", "legacy, text"}, {299, "-", "☃"}, {199, "edge", "café!"},
		{299, "-", "plainétail"}, {299, "-", "é"}, {299, "-", "Hi�"},
		{299, "-", "=?utf-8?B?invalid?="}, {299, "-", "=?utf-8?Q?=GG?= ok"},
		{299, "-", "=?utf-8?Q?kept_literal?= =?unknown?B?eA==?="},
		{299, "-", "ok x end"}, {299, "-", `"quoted",\`},
	}
	return fields, want
}

func TestAPIWarningsUpstreamEncoded(t *testing.T) {
	fields, want := legacyWarningFields()
	got, errs := utilnet.ParseWarningHeaders(fields)
	if len(errs) != 4 || len(got) != len(want) {
		t.Fatalf("got %d warnings and %d errors", len(got), len(errs))
	}
	for i, w := range got {
		if (observedWarning{w.Code, w.Agent, w.Text}) != want[i] {
			t.Fatalf("warning %d differs", i)
		}
	}
	// The MIME decoder joins fragments before the Warning parser validates
	// the result. An unsupported charset instead preserves the complete text.
	d := new(mime.WordDecoder)
	if text, err := d.DecodeHeader("=?UTF-8?Q?=C3?= =?UTF-8?B?qQ==?="); err != nil || text != "é" {
		t.Fatal("split UTF-8 word")
	}
	if _, err := d.DecodeHeader("=?UTF-8?Q?ok?= =?unknown?Q?x?="); err == nil {
		t.Fatal("expected unknown charset error")
	}
	// The pinned decoder has no inbox limit. A short ASCII input can
	// expand above the native 2048-byte decoded-text budget.
	for _, n := range []int{2048, 2049} {
		raw := "=?US-ASCII?B?" + base64.StdEncoding.EncodeToString(append(bytes.Repeat([]byte{0xff}, n/3), bytes.Repeat([]byte{'x'}, n%3)...)) + "?="
		entries, err := utilnet.ParseWarningHeaders([]string{`299 - "` + raw + `"`})
		if len(err) != 0 || len(entries) != 1 || len(entries[0].Text) != n {
			t.Fatalf("expanded size %d changed", n)
		}
	}
}

// Both clients must see only final API responses, including an exhausted
// retry and a watch handshake. No connection or event-level deduplication.
func checkAPIWarnings(t *testing.T, run warningsRunner) {
	for _, h2 := range []bool{false, true} {
		for _, denied := range []bool{false, true} {
			t.Run(fmt.Sprintf("http%d/denied=%t", map[bool]int{false: 1, true: 2}[h2], denied), func(t *testing.T) {
				type step struct {
					method, path, query string
					code                int
					body                string
					warnings            []string
				}
				page := func(next string) string {
					return fmt.Sprintf(`{"apiVersion":"v1","kind":"ConfigMapList","metadata":{"resourceVersion":"4","continue":%q},"items":[%s]}`, next, warningIdentity)
				}
				legacy, decoded := legacyWarningFields()
				steps := []step{
					{"GET", warningRoot, "", 200, `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","namespaced":true,"kind":"ConfigMap"}]}`, []string{`299 - "discovery"`}},
					{"GET", warningObject, "", 429, warningBusy, []string{`299 - "discarded"`}},
					{"GET", warningObject, "", 200, warningIdentity, []string{
						`299 host:80 "a, b \"quoted\" \\ ok" "Mon, 01 Jan 2001 00:00:00 GMT", 199 - "first"`,
						`299 - "first", malformed, 299 - "ignored"`, `broken`, "299 - \"bad\u0085control\"", `299 - "first", 299 - ""`,
					}},
					{"POST", warningCollection, "", 201, warningIdentity, []string{`299 - "created"`}},
					{"PUT", warningObject, "", 200, warningIdentity, []string{`299 - "écrit"`}},
					{"PATCH", warningObject, "", 200, warningIdentity, append([]string{`299 - "patched"`}, legacy...)},
					{"GET", warningCollection, "limit=1", 200, page("more"), []string{`299 - "page 1"`}},
					{"GET", warningCollection, "continue=more&limit=1", 200, strings.Replace(page(""), "demo", "next", 1), []string{`299 - "page 2"`}},
					{"DELETE", warningObject, "", 200, warningIdentity, []string{`299 - "deleted"`}},
					{"GET", warningObject, "", 403, warningStatus, []string{`299 - "denied"`}},
					{"GET", warningObject, "", 429, warningBusy, []string{`299 - "discarded"`}},
					{"GET", warningObject, "", 429, warningBusy, []string{`299 - "exhausted"`}},
					{"GET", warningCollection, "watch=true", 429, warningBusy, []string{`299 - "discarded watch"`}},
				}
				want := []observedWarning{{299, "-", "discovery"}, {299, "host:80", `a, b "quoted" \ ok`}, {199, "-", "first"}, {299, "-", "first"}, {299, "-", "first"}, {299, "-", ""},
					{299, "-", "created"}, {299, "-", "écrit"}, {299, "-", "patched"}}
				want = append(want, decoded...)
				want = append(want, []observedWarning{{299, "-", "page 1"}, {299, "-", "page 2"}, {299, "-", "deleted"}, {299, "-", "denied"}, {299, "-", "exhausted"}}...)
				if denied {
					steps = append(steps, step{"GET", warningCollection, "watch=true", 403, warningStatus, []string{`299 - "watch denied"`}})
					want = append(want, observedWarning{299, "-", "watch denied"})
				} else {
					steps = append(steps, step{"GET", warningCollection, "watch=true", 200, `{"type":"ADDED","object":` + warningIdentity + "}\n", []string{`299 - "watch"`}})
					want = append(want, observedWarning{299, "-", "watch"})
				}
				var mu sync.Mutex
				count := 0
				server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					defer mu.Unlock()
					count++
					if count > len(steps) {
						t.Error("unexpected extra request")
						w.WriteHeader(400)
						return
					}
					s := steps[count-1]
					if r.Method != s.method || r.URL.Path != s.path || r.URL.Query().Encode() != s.query || (r.ProtoMajor == 2) != h2 {
						t.Errorf("request %d differs in method, path, query or HTTP version", count)
						w.WriteHeader(400)
						return
					}
					if h2 && r.Header.Get("Authorization") != "Bearer "+warningToken {
						t.Error("missing loopback credential")
					}
					if r.Header.Get("Warning") != "" {
						t.Error("warning reflected into request")
					}
					_, _ = io.Copy(io.Discard, r.Body)
					if count == 3 {
						w.Header().Set("Warning", `299 - "informational"`)
						w.WriteHeader(103)
						w.Header().Del("Warning")
						w.Header().Set("Trailer", "Warning")
					}
					w.Header().Set("Content-Type", "application/json")
					for _, line := range s.warnings {
						w.Header().Add("Warning", line)
					}
					if s.code == 429 {
						w.Header().Set("Retry-After", "0")
					}
					w.WriteHeader(s.code)
					_, _ = io.WriteString(w, s.body)
					if count == 3 {
						w.Header().Set("Warning", `299 - "trailer"`)
					}
				}))
				server.EnableHTTP2 = h2
				var ca []byte
				if h2 {
					ca = warningTLS(t, server)
				} else {
					server.Start()
				}
				defer server.Close()
				ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
				defer cancel()
				err := run(ctx, server.URL, ca, denied, want)
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					t.Fatalf("%v after %d requests", err, count)
				}
				if count != len(steps) {
					t.Fatalf("saw %d requests, want %d", count, len(steps))
				}
			})
		}
	}
}

// Use a real rest.WarningHandlerWithContext, which receives all warning
// codes and duplicate entries. The default logger filters these separately.
func TestAPIWarningsUpstream(t *testing.T) {
	checkAPIWarnings(t, func(ctx context.Context, host string, ca []byte, denied bool, want []observedWarning) error {
		recorder := new(warningRecorder)
		cfg := &rest.Config{Host: host, APIPath: "/api", QPS: -1,
			Proxy:                     func(*http.Request) (*url.URL, error) { return nil, nil },
			ContentConfig:             rest.ContentConfig{GroupVersion: &schema.GroupVersion{Version: "v1"}, NegotiatedSerializer: scheme.Codecs.WithoutConversion()},
			WarningHandlerWithContext: recorder}
		if len(ca) > 0 {
			cfg.CAData = ca
			cfg.BearerToken = warningToken
		}
		api, err := rest.RESTClientFor(cfg)
		if err != nil {
			return err
		}
		defer api.Client.CloseIdleConnections()
		for i, req := range []*rest.Request{
			api.Get().AbsPath(warningRoot),
			api.Get().AbsPath(warningObject),
			api.Post().AbsPath(warningCollection).Body([]byte(warningIdentity)),
			api.Put().AbsPath(warningObject).Body([]byte(warningIdentity)),
			api.Patch(types.MergePatchType).AbsPath(warningObject).Body([]byte("{}")),
			api.Get().AbsPath(warningCollection).Param("limit", "1"),
			api.Get().AbsPath(warningCollection).Param("limit", "1").Param("continue", "more"),
			api.Delete().AbsPath(warningObject),
			api.Get().AbsPath(warningObject),
			api.Get().AbsPath(warningObject),
		} {
			err := req.BackOffWithContext(nil).MaxRetries(1).Do(ctx).Error()
			if (i < 8 && err != nil) || (i == 8 && !apierrors.IsForbidden(err)) || (i == 9 && !apierrors.IsTooManyRequests(err)) {
				return fmt.Errorf("unexpected response for operation %d", i)
			}
		}
		stream, err := api.Get().AbsPath(warningCollection).Param("watch", "true").BackOffWithContext(nil).MaxRetries(1).Watch(ctx)
		if stream != nil {
			defer stream.Stop()
		}
		if (denied && !apierrors.IsForbidden(err)) || (!denied && err != nil) {
			return errors.New("unexpected watch status")
		}
		if !slices.Equal(recorder.got, want) {
			return fmt.Errorf("warning sequence differs (%d, want %d)", len(recorder.got), len(want))
		}
		if !denied {
			select {
			case event := <-stream.ResultChan():
				if event.Type != watch.Added {
					return errors.New("missing added event")
				}
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
}

// The native inbox deliberately limits accepted field bytes, entry count and
// unescaped text length. Keep evidence of the larger legacy parser surface.
func TestAPIWarningsUpstreamLimits(t *testing.T) {
	long := strings.Repeat("x", 2049)
	lines := []string{`299 - "=?utf-8?Q?legacy=2C_text?="`, `299 - "` + long + `"`}
	for i := 0; i < 16; i++ {
		lines = append(lines, `299 - "repeat"`)
	}
	got, errs := utilnet.ParseWarningHeaders(lines)
	if len(errs) != 0 || len(got) != 18 || got[0].Text != "legacy, text" || got[1].Text != long {
		t.Error("pinned Warning parser changed its encoded-word or size behavior")
	}
}
