//go:build envtest

package integration

import (
	"context"
	"flag"
	"net"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/transport"
)

// client-go's polling interval is process-wide. Other tests create long
// lived transports, so run just this upstream manager in its own Go process.
// No auxiliary process is used by the Blood operator.
func TestKubernetesClientCertificateRefresh(t *testing.T) {
	if flag.NArg() == 3 && flag.Arg(0) == "refresh-manager" {
		server, err := url.Parse(flag.Arg(1))
		if err != nil || server.Scheme != "https" || !net.ParseIP(server.Hostname()).IsLoopback() || server.User != nil || server.Port() == "" {
			t.Fatal("expected a disposable loopback control plane")
		}
		transport.CertCallbackRefreshDuration = 100 * time.Millisecond
		config := &rest.Config{Host: server.String(), TLSClientConfig: rest.TLSClientConfig{
			CAFile: "ca.crt", CertFile: "user.crt", KeyFile: "user.key",
		}}
		ctx, cancel := signal.NotifyContext(t.Context(), syscall.SIGTERM)
		defer cancel()
		checkAPI(t, RunUpstreamGreeting(ctx, config, flag.Arg(2)))
		return
	}
	compareClientCertificateReload(t, true)
}

func refreshManagerProcess(t *testing.T, c *testCluster) func(context.Context, string, ...string) *exec.Cmd {
	t.Helper()
	test, err := os.Executable()
	checkAPI(t, err)
	return func(ctx context.Context, _ string, _ ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, test, "-test.run=^TestKubernetesClientCertificateRefresh$", "--", "refresh-manager", c.cfg.Host, c.ns)
		cmd.Dir = c.dir
		cmd.Env = []string{"PATH=", "HOME=" + c.dir, "KUBECONFIG=" + filepath.Join(c.dir, "unused")}
		return cmd
	}
}

// No disconnect or controller input during this part of the test. The API
// audit records must show two new watches with the replacement certificate
// before the application performs its next operation.
func waitForClientRotation(t *testing.T, c *testCluster, log, initial, renewed string, next *rest.Config) {
	t.Helper()
	read := func() map[string]int { return clientCertificateAudit(t, log, c.ns, initial, renewed) }
	original := read()
	for _, key := range []string{"initial watch greetings", "initial watch configmaps"} {
		if original[key] == 0 {
			t.Fatalf("missing active watch %q: %v", key, original)
		}
	}
	publishWebhookSecret(t, c.dir, "mismatch", next.CertData, c.cfg.KeyData)
	// Wait more than three polling periods. A broken replacement cannot
	// disrupt either active stream. The shared tests also exercise this with
	// a fully parsed but different user, and an unchanged PEM pair.
	timer := time.NewTimer(360 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-t.Context().Done():
		t.Fatal("cancelled while observing original watches")
	}
	middle := read()
	for _, key := range []string{"initial watch greetings", "initial watch configmaps"} {
		if middle[key] != original[key] {
			t.Fatalf("broken replacement reopened watch %q", key)
		}
	}
	publishWebhookSecret(t, c.dir, "renewed", next.CertData, next.KeyData)
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for {
		seen := read()
		if seen["renewed watch greetings"] > 0 && seen["renewed watch configmaps"] > 0 {
			return
		}
		select {
		case <-deadline.C:
			t.Fatalf("watch rotation without disconnect: %v", seen)
		case <-t.Context().Done():
			t.Fatal("cancelled while observing new watches")
		case <-tick.C:
		}
	}
}
