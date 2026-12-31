//go:build envtest

package integration

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"
)

// Register a normal handler on the pinned controller-runtime server.
// The HTTP server owns framing and the GET-to-HEAD fallback.
func serveWebhookResponse(w http.ResponseWriter, r *http.Request) {
	const text = "text/plain; charset=utf-8"
	h := w.Header()
	switch r.PathValue("kind") {
	case "text":
		h.Set("Content-Type", text)
		h.Set("Cache-Control", "no-store")
		h.Set("ETag", `"v1"`)
		h.Set("X-Worker", "controller")
		_, _ = io.WriteString(w, "ready ✓\n")
	case "accepted":
		h.Set("Content-Type", "application/json")
		h.Set("X-Result", "queued")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"accepted":true}`)
	case "empty":
		h.Set("X-Result", "empty")
		w.WriteHeader(http.StatusNoContent)
	case "busy":
		h.Set("Content-Type", text)
		h.Set("Retry-After", "3")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, "busy\n")
	case "unavailable":
		h.Set("Content-Type", "application/json")
		h.Set("Retry-After", "5")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"ready":false}`)
	default:
		h.Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
	}
}

func TestKubernetesWebhookResponses(t *testing.T) {
	dir := t.TempDir()
	ca, issue := rotationIssuer(t, labService)
	clientCA, caller := issueTLSFixture(t, x509.ExtKeyUsageClientAuth)
	leaf, cert := issue(t), caller(t)
	file := func(name string) string { return filepath.Join(dir, name) }
	for name, data := range map[string][]byte{"tls.crt": leaf.cert, "tls.key": leaf.key, "client-ca.crt": clientCA} {
		checkAPI(t, os.WriteFile(file(name), data, 0600))
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		t.Fatal("missing server CA")
	}
	key, err := tls.X509KeyPair(cert.cert, cert.key)
	checkAPI(t, err)
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			listen, err := net.Listen("tcp4", "127.0.0.1:0")
			checkAPI(t, err)
			address := listen.Addr().String()
			port := listen.Addr().(*net.TCPAddr).Port
			checkAPI(t, listen.Close())
			var upstream func(context.Context) error
			if binary == "upstream" {
				s := upstreamAdmissionServer(dir, port)
				s.WebhookMux().HandleFunc("GET /webhook/responses/{kind}", serveWebhookResponse)
				upstream = s.Start
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := exec.CommandContext(ctx, "../../.build/"+binary, "webhook", address, "--webhook-responses",
					"--tls-cert-file="+file("tls.crt"), "--tls-key-file="+file("tls.key"), "--webhook-client-ca-file="+file("client-ca.crt"))
				cmd.Env = []string{"PATH=", "HOME=" + dir}
				return cmd
			}, upstream)
			defer run.stop(t)
			checkWebhookPeer(t, run, address, ca, cert)
			base := "https://" + address + "/webhook/responses/"
			config := &tls.Config{ServerName: labService, MinVersion: tls.VersionTLS13, RootCAs: pool}
			anon := &http.Client{Transport: &http.Transport{TLSClientConfig: config, DisableKeepAlives: true}, Timeout: 3 * time.Second}
			defer anon.CloseIdleConnections()
			if res, err := anon.Get(base + "text"); err == nil {
				res.Body.Close()
				t.Fatal("anonymous client reached custom handler")
			} else if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				t.Fatal("anonymous TLS request timed out")
			}
			credentials := config.Clone()
			credentials.Certificates = []tls.Certificate{key}
			trusted := &http.Client{Transport: &http.Transport{TLSClientConfig: credentials, DisableKeepAlives: true}, Timeout: 3 * time.Second}
			defer trusted.CloseIdleConnections()
			const plain = "text/plain; charset=utf-8"
			for _, tc := range []struct {
				kind        string
				code        int
				media, body string
				headers     map[string]string
			}{
				{"text", 200, plain, "ready ✓\n", map[string]string{"Cache-Control": "no-store", "ETag": `"v1"`, "X-Worker": "controller"}},
				{"accepted", 202, "application/json", `{"accepted":true}`, map[string]string{"X-Result": "queued"}},
				{"empty", 204, "", "", map[string]string{"X-Result": "empty"}},
				{"busy", 429, plain, "busy\n", map[string]string{"Retry-After": "3"}},
				{"unavailable", 503, "application/json", `{"ready":false}`, map[string]string{"Retry-After": "5"}},
			} {
				for _, method := range []string{"GET", "HEAD"} {
					req, err := http.NewRequestWithContext(ctx, method, base+tc.kind+"?kind=ignored", nil)
					checkAPI(t, err)
					res, err := trusted.Do(req)
					checkAPI(t, err)
					body, err := io.ReadAll(io.LimitReader(res.Body, 4096))
					res.Body.Close()
					checkAPI(t, err)
					wantBody := tc.body
					if method == "HEAD" {
						wantBody = ""
					}
					if res.StatusCode != tc.code || string(body) != wantBody {
						t.Fatalf("%s %s: %d %q", method, tc.kind, res.StatusCode, body)
					}
					for _, name := range []string{"Content-Type", "Content-Length", "Cache-Control", "ETag", "Retry-After", "X-Worker", "X-Result"} {
						value := tc.headers[name]
						if name == "Content-Type" {
							value = tc.media
						}
						if name == "Content-Length" && tc.code != 204 {
							value = strconv.Itoa(len(tc.body))
						}
						var want []string
						if value != "" {
							want = []string{value}
						}
						if got := res.Header.Values(name); !slices.Equal(got, want) {
							t.Fatalf("%s %s: %s %q, want %q", method, tc.kind, name, got, want)
						}
					}
				}
			}
			holdAdmission(t, address, credentials, "dev", "approved", "hello")(true)
			holdAdmission(t, address, credentials, "dev", "denied", "   ")(false)
		})
	}
}
