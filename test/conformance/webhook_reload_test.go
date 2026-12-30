package conformance

import (
	"bufio"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestWebhookReload(t *testing.T) {
	binary := clientBinary(t)
	const reload = "--tls-reload-ms="
	type identity struct {
		trust     *tls.Config
		cert, key string
	}
	issue := func(t *testing.T) identity {
		t.Helper()
		trust, cert, key := webhookCert(t)
		trust.ServerName = "127.0.0.1"
		return identity{trust, strings.TrimPrefix(cert, "--tls-cert-file="), strings.TrimPrefix(key, "--tls-key-file=")}
	}
	replace := func(t *testing.T, target, source string) {
		t.Helper()
		b, err := os.ReadFile(source)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(target+".new", b, 0600); err != nil {
			t.Fatal(err)
		}
		if err = os.Rename(target+".new", target); err != nil {
			t.Fatal(err)
		}
	}
	start := func(t *testing.T, operator bool, pair identity, extra ...string) (*reconcileAPI, string) {
		t.Helper()
		a := &reconcileAPI{}
		var address string
		a.queueAPI = startScripted(t, binary, func(s *httptest.Server) []string {
			s.Start()
			l := loopback(t)
			address = l.Addr().String()
			l.Close()
			args := []string{"webhook", address}
			if operator {
				args = []string{"operator", strings.TrimPrefix(s.URL, "http://127.0.0.1:"), "dev", "--watch", "--webhook-bind-address=" + address}
			}
			args = append(args, "--tls-cert-file="+pair.cert, "--tls-key-file="+pair.key)
			return append(args, extra...)
		})
		return a, address
	}
	// Every identity is issued by its own ephemeral CA. Trust exactly the
	// expected issuer on each new connection, with no session resumption.
	connect := func(t *testing.T, address string, pair identity) *tls.Conn {
		t.Helper()
		timeout := time.Now().Add(3 * time.Second)
		for {
			raw, err := net.DialTimeout("tcp", address, time.Second)
			if err == nil {
				c := tls.Client(raw, pair.trust.Clone())
				t.Cleanup(func() { c.Close() })
				c.SetDeadline(time.Now().Add(4 * time.Second))
				if err = c.Handshake(); err != nil {
					t.Fatal(err)
				}
				return c
			}
			if time.Now().After(timeout) {
				t.Fatal(err)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	health := func(t *testing.T, c *tls.Conn) {
		t.Helper()
		defer c.Close()
		if _, err := io.WriteString(c, "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		r, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		body, err := io.ReadAll(r.Body)
		if err != nil || r.StatusCode != 200 || strings.TrimSpace(string(body)) != "ok" {
			t.Fatalf("healthz %d %q %v", r.StatusCode, body, err)
		}
	}
	for _, mode := range []string{"standalone", "operator", "disabled", "long-delay"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			files, next, last := issue(t), issue(t), issue(t)
			args := []string{reload + "80"}
			if mode == "disabled" {
				args = nil
			} else if mode == "long-delay" {
				args = []string{reload + "86400000"}
			}
			a, address := start(t, mode == "operator", files, args...)
			var held []request
			if mode == "operator" {
				held = append(held, a.expect("GET", "/apis/lab.example/v1", nil))
			}
			original := connect(t, address, files)
			replace(t, files.cert, next.cert)
			replace(t, files.key, next.key)
			check := func(want identity) {
				t.Helper()
				time.Sleep(125 * time.Millisecond)
				health(t, connect(t, address, want))
			}
			if mode == "disabled" || mode == "long-delay" {
				check(files)
			} else {
				check(next)
				// A mismatched pair, a missing key and malformed PEM must all
				// leave the most recently accepted pair in service.
				replace(t, files.cert, last.cert)
				check(next)
				if err := os.Remove(files.key); err != nil {
					t.Fatal(err)
				}
				check(next)
				replace(t, files.key, last.key)
				if err := os.WriteFile(files.cert, []byte("malformed fixture"), 0600); err != nil {
					t.Fatal(err)
				}
				check(next)
				replace(t, files.cert, last.cert)
				check(last)
			}
			health(t, original)
			stopManager(a, syscall.SIGTERM, held...)
		})
	}
	pair := issue(t)
	for _, mode := range []string{"standalone", "operator"} {
		for name, value := range map[string]string{"zero": "0", "empty": "", "signed": "+1", "negative": "-1", "fraction": "0.5", "overflow": "86400001", "duplicate": "1 " + reload + "2"} {
			t.Run(mode+"-invalid-"+name, func(t *testing.T) {
				a, _ := start(t, mode == "operator", pair, strings.Fields(reload+value)...)
				a.finish(true)
			})
		}
	}
	t.Run("operator-no-webhook", func(t *testing.T) {
		startRuntime(t, binary, "operator", "dev --watch "+reload+"100", false).finish(true)
	})
}
