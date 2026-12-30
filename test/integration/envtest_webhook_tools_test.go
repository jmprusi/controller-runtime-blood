//go:build envtest

package integration

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Register ordinary HTTP handlers alongside admission endpoints. The same
// client CA must protect the mux and the health and review endpoints.
func TestKubernetesWebhookMux(t *testing.T) {
	dir := t.TempDir()
	ca, issue := rotationIssuer(t, labService)
	leaf := issue(t)
	clientCA, caller := issueTLSFixture(t, x509.ExtKeyUsageClientAuth)
	cert := caller(t)
	for path, data := range map[string][]byte{"tls.crt": leaf.cert, "tls.key": leaf.key, "client-ca.crt": clientCA} {
		checkAPI(t, os.WriteFile(filepath.Join(dir, path), data, 0600))
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		t.Fatal("invalid fixture CA")
	}
	key, err := tls.X509KeyPair(cert.cert, cert.key)
	checkAPI(t, err)
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			listen, err := net.Listen("tcp4", "127.0.0.1:0")
			checkAPI(t, err)
			address := listen.Addr().String()
			port := listen.Addr().(*net.TCPAddr).Port
			checkAPI(t, listen.Close())
			var upstream func(context.Context) error
			if binary == "upstream" {
				s := upstreamAdmissionServer(dir, port)
				check := s.StartedChecker()
				if check(nil) == nil {
					t.Fatal("reported started before binding")
				}
				s.WebhookMux().HandleFunc("GET /webhook/started", func(w http.ResponseWriter, r *http.Request) {
					if check(r) != nil {
						w.WriteHeader(503)
						return
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"started":true}`)
				})
				s.WebhookMux().HandleFunc("POST /webhook/check-message", func(w http.ResponseWriter, r *http.Request) {
					var input struct{ Message string }
					if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
						w.WriteHeader(400)
						return
					}
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]bool{"valid": strings.TrimSpace(input.Message) != "" && len([]rune(input.Message)) <= 80})
				})
				installItemRoutes(s.WebhookMux())
				upstream = s.Start
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := exec.CommandContext(ctx, "../../.build/"+binary, "webhook", address, "--webhook-tools",
					"--tls-cert-file="+filepath.Join(dir, "tls.crt"), "--tls-key-file="+filepath.Join(dir, "tls.key"),
					"--webhook-client-ca-file="+filepath.Join(dir, "client-ca.crt"))
				cmd.Env = []string{"PATH=", "HOME=" + dir}
				return cmd
			}, upstream)
			defer run.stop(t)
			checkWebhookPeer(t, run, address, ca, cert)
			client := func(auth bool) *http.Client {
				cfg := &tls.Config{RootCAs: pool, ServerName: labService, MinVersion: tls.VersionTLS13}
				if auth {
					cfg.Certificates = []tls.Certificate{key}
				}
				return &http.Client{Transport: &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true}, Timeout: 2 * time.Second}
			}
			rejected, trusted := client(false), client(true)
			defer rejected.CloseIdleConnections()
			defer trusted.CloseIdleConnections()
			for _, test := range []struct {
				method, path, body, result string
			}{
				{"GET", "/webhook/started?probe=1", "", `{"started":true}`},
				{"GET", "/webhook/items/current", "", `{"current":true}`},
				{"HEAD", "/webhook/items/current", "", `{"current":true}`},
				{"DELETE", "/webhook/items/current", "", `{"name":"current","method":"DELETE"}`},
				{"GET", "/webhook/items/alpha.2?name=other", "", `{"name":"alpha.2","method":"GET"}`},
				{"HEAD", "/webhook/items/alpha.2", "", `{"name":"alpha.2","method":"GET"}`},
				{"POST", "/webhook/items/beta", `{"message":"ok","name":"wrong"}`, `{"name":"beta","method":"POST","valid":true}`},
				{"PUT", "/webhook/items/current", `{"message":" " }`, `{"name":"current","method":"PUT","valid":false}`},
				{"PATCH", "/webhook/items/patch-test", `{"message":"ok","method":"GET"}`, `{"name":"patch-test","method":"PATCH","valid":true}`},
				{"POST", "/webhook/check-message", `{"message":"Hi"}`, `{"valid":true}`},
				{"POST", "/webhook/check-message", `{"message":" "}`, `{"valid":false}`},
			} {
				request := func() *http.Request {
					req, err := http.NewRequestWithContext(ctx, test.method, "https://"+address+test.path, strings.NewReader(test.body))
					checkAPI(t, err)
					if test.body != "" {
						req.Header.Set("Content-Type", "application/json")
					}
					return req
				}
				if resp, err := rejected.Do(request()); err == nil {
					resp.Body.Close()
					t.Fatalf("anonymous request reached %s", test.path)
				}
				resp, err := trusted.Do(request())
				checkAPI(t, err)
				body, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
				resp.Body.Close()
				checkAPI(t, err)
				if test.method == http.MethodHead {
					if resp.StatusCode != 200 || resp.ContentLength != int64(len(test.result)) || len(body) != 0 {
						t.Fatalf("HEAD %s: %d bytes=%d want %d", test.path, resp.StatusCode, resp.ContentLength, len(test.result))
					}
					continue
				}
				if resp.StatusCode != 200 || strings.TrimSpace(string(body)) != test.result {
					t.Fatalf("%s %s: %d %q", test.method, test.path, resp.StatusCode, body)
				}
			}
		})
	}
}

// Register the same method-specific patterns on controller-runtime's
// standard ServeMux. HEAD uses the representation selected for GET.
func installItemRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /webhook/items/current", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"current":true}`)
	})
	for _, method := range []string{"GET", "DELETE", "POST", "PUT", "PATCH"} {
		mux.HandleFunc(method+" /webhook/items/{name}", func(w http.ResponseWriter, req *http.Request) {
			item := struct {
				Name   string `json:"name"`
				Method string `json:"method"`
				Valid  *bool  `json:"valid,omitempty"`
			}{Name: req.PathValue("name"), Method: method}
			if method != "GET" && method != "DELETE" {
				var in struct{ Message string }
				if json.NewDecoder(req.Body).Decode(&in) != nil {
					w.WriteHeader(400)
					return
				}
				valid := strings.TrimSpace(in.Message) != "" && len([]rune(in.Message)) <= 80
				item.Valid = &valid
			}
			data, _ := json.Marshal(item)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(data)
		})
	}
}
