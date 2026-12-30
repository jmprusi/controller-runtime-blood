//go:build envtest

package integration

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

// Kubernetes Secret volumes keep the mounted filenames stable. Switch both
// targets by renaming the ..data symlink, without rewriting either leaf link.
func publishWebhookSecret(t *testing.T, dir, revision string, cert, key []byte) {
	t.Helper()
	target := filepath.Join(dir, revision)
	checkAPI(t, os.Mkdir(target, 0700))
	for filename, data := range map[string][]byte{"tls.crt": cert, "tls.key": key} {
		if data != nil {
			checkAPI(t, os.WriteFile(filepath.Join(target, filename), data, 0600))
		}
	}
	staged := filepath.Join(dir, "..next")
	checkAPI(t, os.Symlink(revision, staged))
	checkAPI(t, os.Rename(staged, filepath.Join(dir, "..data")))
}

func TestKubernetesWebhookRotation(t *testing.T) {
	cfg, opts := startControlPlane(t)
	ca, issue := rotationIssuer(t)
	opts.LocalServingCAData = ca
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		t.Fatal("invalid temporary serving CA")
	}
	dyn, err := dynamic.NewForConfig(cfg)
	checkAPI(t, err)
	greetings := dyn.Resource(schema.GroupVersionResource{Group: "lab.example", Version: "v1", Resource: "greetings"}).Namespace("default")
	installed := false
	// Reuse the control plane, endpoint and webhook configurations. Each
	// server is shut down by startWebhook's cleanup before the next starts.
	for _, mode := range webhookModes {
		t.Run(mode.label(), func(t *testing.T) {
			var worker *testCluster
			if mode.together {
				worker = provisionOperator(t, cfg, "rotate-"+mode.binary)
			}
			initial, next := issue(t), issue(t)
			dir := t.TempDir()
			for _, name := range []string{"tls.crt", "tls.key"} {
				checkAPI(t, os.Symlink(filepath.Join("..data", name), filepath.Join(dir, name)))
			}
			publishWebhookSecret(t, dir, "initial", initial.cert, initial.key)
			local := opts
			local.LocalServingCertDir = dir
			const interval = 40 * time.Millisecond
			base := startWebhook(t, mode.binary, local, worker, fmt.Sprintf("--tls-reload-ms=%d", interval.Milliseconds()))
			if !installed {
				installGreetingHooks(t, cfg, base, local)
				installed = true
			}
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			obj := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "lab.example/v1", "kind": "Greeting",
				"metadata": map[string]any{"name": "rotation", "namespace": "default"},
				"spec":     map[string]any{},
			}}
			connect := func(phase string, want rotationLeaf) *tls.Conn {
				t.Helper()
				// No session cache or pooled transport: verify the exact leaf
				// presented by a fresh TLS 1.3 handshake, not merely its issuer.
				config := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}
				conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", strings.TrimPrefix(base, "https://"), config)
				if err != nil {
					t.Fatalf("%s: fresh handshake: %v", phase, err)
				}
				peer := conn.ConnectionState().PeerCertificates[0]
				if !bytes.Equal(peer.Raw, want.der) {
					conn.Close()
					t.Fatalf("%s: unexpected serving certificate serial %s", phase, peer.SerialNumber)
				}
				return conn
			}
			checkGreetingAdmission(t, ctx, greetings, obj, "initial", true)
			connect("initial", initial).Close()
			replace := func(phase string, cert, key []byte, want rotationLeaf) {
				t.Helper()
				publishWebhookSecret(t, dir, phase, cert, key)
				// The first new connection after the interval must work. Do
				// not mask a transient broken pair with handshake retries.
				time.Sleep(2 * interval)
				connect(phase, want).Close()
				checkGreetingAdmission(t, ctx, greetings, obj, phase, false)
			}
			replace("missing-key", next.cert, nil, initial)
			replace("malformed", []byte("bad PEM"), next.key, initial)
			replace("mismatched", next.cert, initial.key, initial)
			held := connect("before switch", initial)
			defer held.Close()
			replace("valid", next.cert, next.key, next)
			// Each webhook connection serves one request. Delay that request
			// until the listener has completed handshakes with the new leaf.
			checkAPI(t, held.SetDeadline(time.Now().Add(2*time.Second)))
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/healthz", nil)
			checkAPI(t, err)
			checkAPI(t, req.Write(held))
			resp, err := http.ReadResponse(bufio.NewReader(held), req)
			checkAPI(t, err)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("established connection returned %s", resp.Status)
			}
			replace("broken-after-switch", initial.cert, next.key, next)
			replace("restored", initial.cert, initial.key, initial)
		})
	}
}
