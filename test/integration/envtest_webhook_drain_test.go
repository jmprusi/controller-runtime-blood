//go:build envtest

package integration

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	admission "k8s.io/api/admission/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// A 100 response proves the handler reached the body reader. The test owns
// the last byte, so a signal can never race with normal request completion.
func holdAdmission(t *testing.T, address string, credentials *tls.Config, ns, uid, message string) func(bool) {
	t.Helper()
	body := fmt.Sprintf(`{"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview","request":{
        "uid":%q,"operation":"CREATE","namespace":%q,"name":"trial",
        "kind":{"group":"lab.example","version":"v1","kind":"Greeting"},
        "resource":{"group":"lab.example","version":"v1","resource":"greetings"},
        "userInfo":{"username":"test"},
        "object":{"apiVersion":"lab.example/v1","kind":"Greeting",
        "metadata":{"namespace":%q,"name":"trial"},"spec":{"message":%q}}}}`, uid, ns, ns, message)

	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp4", address, credentials)
	checkAPI(t, err)
	t.Cleanup(func() { conn.Close() })
	checkAPI(t, conn.SetDeadline(time.Now().Add(8*time.Second)))
	_, err = fmt.Fprintf(conn, "POST /validate-greetings HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nExpect: 100-continue\r\nContent-Length: %d\r\nConnection: close\r\n\r\n", address, len(body))
	checkAPI(t, err)
	in := bufio.NewReader(conn)
	req := &http.Request{Method: http.MethodPost}
	interim, err := http.ReadResponse(in, req)
	checkAPI(t, err)
	interim.Body.Close()
	if interim.StatusCode != http.StatusContinue {
		t.Fatalf("no body barrier for %s: %s", uid, interim.Status)
	}
	_, err = io.WriteString(conn, body[:len(body)-1])
	checkAPI(t, err)
	return func(allowed bool) {
		t.Helper()
		_, err := io.WriteString(conn, body[len(body)-1:])
		checkAPI(t, err)
		reply, err := http.ReadResponse(in, req)
		checkAPI(t, err)
		defer reply.Body.Close()
		defer conn.Close()
		var review admission.AdmissionReview
		err = json.NewDecoder(reply.Body).Decode(&review)
		checkAPI(t, err)
		result := review.Response
		if reply.StatusCode != 200 || result == nil || string(result.UID) != uid || result.Allowed != allowed ||
			!allowed && (result.Result == nil || result.Result.Code != 422) {
			t.Fatalf("review after cancellation: HTTP %s, expected %s allowed=%t, got %+v", reply.Status, uid, allowed, result)
		}
	}
}

func TestKubernetesWebhookDrain(t *testing.T) {
	compareKubernetesShutdown(t, "--webhook-drain-ms=4000", 4*time.Second, shutdownDrained)
}

func TestKubernetesGracefulShutdown(t *testing.T) {
	compareKubernetesShutdown(t, "--graceful-shutdown-timeout-ms=4000", 4*time.Second, shutdownDrained)
}

func TestKubernetesGracefulTimeout(t *testing.T) {
	compareKubernetesShutdown(t, "--graceful-shutdown-timeout-ms=450", 450*time.Millisecond, shutdownTimeout)
}

// The operator can choose upstream's forced-stop handoff. This still
// returns an error to its supervisor and still holds leadership until
// the grace period expires.
func TestKubernetesReleaseOnTimeout(t *testing.T) {
	compareKubernetesShutdown(t, "--graceful-shutdown-timeout-ms=450", 450*time.Millisecond, shutdownTimeoutRelease)
}

type shutdownScenario uint8

const (
	shutdownDrained shutdownScenario = iota
	shutdownOrdered
	shutdownTimeout
	shutdownTimeoutRelease
)

func compareKubernetesShutdown(t *testing.T, option string, grace time.Duration, scenario shutdownScenario) {
	t.Helper()
	ordered := scenario == shutdownOrdered
	expire := scenario == shutdownTimeout || scenario == shutdownTimeoutRelease
	cfg, _ := startControlPlane(t)
	hosts := []string{"upstream", "reference", controllerLab, "greeting"}
	if ordered {
		hosts = []string{"upstream", "reference", controllerLab}
	}
	for _, binary := range hosts {
		t.Run(binary, func(t *testing.T) {
			const lock = "drain-operator"
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "drain-"+binary,
				rbac.PolicyRule{APIGroups: []string{"coordination.k8s.io"}, Resources: []string{"leases"}, Verbs: []string{"create", "get", "patch", "update"}},
				rbac.PolicyRule{APIGroups: []string{"", "events.k8s.io"}, Resources: []string{"events"}, Verbs: []string{"create", "patch", "update"}})
			var watches atomic.Int32
			var reads *shutdownReads
			if ordered {
				reads = makeShutdownReads(t, c)
			}
			trace, gateway := proxyKubeconfigIntercept(t, c, false, func(r *http.Request, op string) bool {
				reads.intercept(t, r, op)
				if strings.HasPrefix(op, "WATCH ") && (strings.HasSuffix(op, "/greetings") || strings.HasSuffix(op, "/configmaps")) {
					watches.Add(1)
					context.AfterFunc(r.Context(), func() { watches.Add(-1) })
				}
				return false
			})
			// Authenticate both directions so the same cohosted server can
			// also run under the existing upstream mTLS admission fixture.
			issued := t.TempDir()
			serverCA, issue := rotationIssuer(t, labService)
			clientCA, caller := issueTLSFixture(t, x509.ExtKeyUsageClientAuth)
			server, peer := issue(t), caller(t)
			file := func(name string) string { return filepath.Join(issued, name) }
			for name, data := range map[string][]byte{"tls.crt": server.cert, "tls.key": server.key, "client-ca.crt": clientCA} {
				checkAPI(t, os.WriteFile(file(name), data, 0600))
			}
			roots := x509.NewCertPool()
			if !roots.AppendCertsFromPEM(serverCA) {
				t.Fatal("invalid CA")
			}
			pair, err := tls.X509KeyPair(peer.cert, peer.key)
			checkAPI(t, err)
			creds := &tls.Config{Certificates: []tls.Certificate{pair}, RootCAs: roots, ServerName: labService, MinVersion: tls.VersionTLS13}
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			checkAPI(t, err)
			port := listener.Addr().(*net.TCPAddr).Port
			address := listener.Addr().String()
			scrape, reader := metricsListener(t)
			defer reader.CloseIdleConnections()
			checkAPI(t, listener.Close())
			var upstream func(context.Context) error
			if binary == "upstream" {
				lease, renew, retry := 30*time.Second, 15*time.Second, time.Second
				mgr, err := manager.New(gateway, manager.Options{
					Metrics: metrics.Options{BindAddress: scrape}, HealthProbeBindAddress: "0", WebhookServer: upstreamAdmissionServer(issued, port),
					Cache:          cache.Options{DefaultNamespaces: map[string]cache.Config{c.ns: {}}},
					Client:         client.Options{Cache: &client.CacheOptions{Unstructured: true}},
					LeaderElection: true, LeaderElectionID: lock, LeaderElectionNamespace: c.ns,
					LeaderElectionReleaseOnCancel: true, LeaseDuration: &lease, RenewDeadline: &renew, RetryPeriod: &retry,
					GracefulShutdownTimeout: &grace,
				})
				checkAPI(t, err)
				mgr.GetWebhookServer()
				reads.register(t, mgr, c.ns)
				upstream = func(ctx context.Context) error { return startUpstreamGreeting(ctx, mgr, "") }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				flags := []string{"kubeconfig", c.ns, "--watch", "--conditions", "--kubeconfig-server-options", "--workers=2", "--leader-elect",
					"--leader-election-id=" + lock, "--leader-election-namespace=" + c.ns, "--leader-election-identity=" + binary,
					"--lease-duration=30", "--renew-deadline=15", "--retry-period=1", "--leader-election-release-on-cancel",
					"--webhook-bind-address=" + address, option, "--metrics-bind-address=" + scrape,
					"--tls-cert-file=" + file("tls.crt"), "--tls-key-file=" + file("tls.key"), "--webhook-client-ca-file=" + file("client-ca.crt")}
				if scenario == shutdownTimeoutRelease {
					flags = append(flags, "--leader-election-release-on-timeout")
				}
				if ordered {
					flags = append([]string{"manager", "kubeconfig", "--watch", "--cache", "--share-informers",
						"--controller=writer,lab.example/v1,Greeting," + c.ns + ",greeting", "--owns=writer,v1,ConfigMap",
						"--monitor-on-stop=commit,leader,v1,ConfigMap," + c.ns + ",leader-stop",
						"--monitor-on-stop=flush,all,v1,ConfigMap," + c.ns + ",replicas-stop"}, flags[4:]...)
				} else if binary != "greeting" {
					flags = append([]string{"operator"}, flags...)
				}
				return c.configured(ctx, binary, flags...)
			}, upstream)
			defer run.stop(t)
			defer reads.release()
			leases := c.admin.CoordinationV1().Leases(c.ns)
			checkWebhookPeer(t, run, address, serverCA, peer)
			awaitOperator(t, run, "leader cache watches", func() (bool, string) { return watches.Load() == 2, fmt.Sprint(watches.Load()) })
			before, err := leases.Get(ctx, lock, metav1.GetOptions{})
			checkAPI(t, err)
			holder := before.Spec.HolderIdentity
			if holder == nil || *holder == "" {
				t.Fatal("no elected controller")
			}
			permit := holdAdmission(t, address, creds, c.ns, "permit", "hello")
			deny := holdAdmission(t, address, creds, c.ns, "deny", " ")
			checkStage := func(want float64) {
				t.Helper()
				awaitOperator(t, run, "diagnostics during webhook shutdown", func() (bool, string) {
					all, ok := readPrometheus(t, reader, scrape)
					if !ok {
						return false, "scrape failed"
					}
					for _, point := range all["controller_runtime_webhook_requests_in_flight"].GetMetric() {
						for _, label := range point.GetLabel() {
							if label.GetName() == "webhook" && label.GetValue() == "/validate-greetings" {
								n := point.GetGauge().GetValue()
								return n == want, fmt.Sprintf("in flight %g, expected %g", n, want)
							}
						}
					}
					return false, "no in-flight metric"
				})
				current, err := leases.Get(ctx, lock, metav1.GetOptions{})
				checkAPI(t, err)
				if current.UID != before.UID || current.Spec.HolderIdentity == nil || *current.Spec.HolderIdentity != *holder {
					t.Fatalf("released leadership with %g reviews pending", want)
				}
			}
			checkStage(2)
			if expire {
				// Both handlers are still reading their bodies. One shared
				// deadline must cut the wait short and report the timeout.
				start := time.Now()
				run.signal()
				// One third of the grace interval leaves both requests
				// pending. A release at signal delivery would be too early.
				select {
				case <-run.done:
					t.Fatalf("premature shutdown after %s: %v", time.Since(start), run.err)
				case <-time.After(grace / 3):
				}
				held, err := leases.Get(ctx, lock, metav1.GetOptions{})
				checkAPI(t, err)
				if held.UID != before.UID || held.Spec.HolderIdentity == nil || *held.Spec.HolderIdentity != *holder ||
					held.Spec.LeaseDurationSeconds == nil || *held.Spec.LeaseDurationSeconds != 30 {
					t.Fatalf("leadership released while admission reviews were still draining: %+v", held.Spec)
				}
				select {
				case <-run.done:
					run.once.Do(run.kill)
				case <-time.After(4 * time.Second):
					t.Fatal("manager did not honor its graceful shutdown deadline")
				}
				elapsed := time.Since(start)
				if run.err == nil || elapsed < grace*8/10 {
					t.Fatalf("expected a grace timeout after %s, got %v after %s", grace, run.err, elapsed)
				}
				// Preserve the safe default separately from the explicit
				// upstream-style timeout handoff.
				wantHolder, wantDuration := *holder, int32(30)
				if binary == "upstream" || scenario == shutdownTimeoutRelease {
					wantHolder, wantDuration = "", 1
				}
				if binary == "upstream" {
					if !strings.Contains(run.err.Error(), "within grace period") {
						t.Fatalf("unexpected upstream shutdown: %v", run.err)
					}
				} else if !strings.Contains(run.out.String(), "graceful shutdown timeout") {
					t.Fatalf("missing shutdown timeout: %v %s", run.err, run.out.String())
				}
				after, err := leases.Get(ctx, lock, metav1.GetOptions{})
				checkAPI(t, err)
				if after.UID != before.UID || after.Spec.HolderIdentity == nil || *after.Spec.HolderIdentity != wantHolder ||
					after.Spec.LeaseDurationSeconds == nil || *after.Spec.LeaseDurationSeconds != wantDuration {
					t.Fatalf("unexpected Lease after forced shutdown: %+v", after.Spec)
				}
				return
			}
			run.signal()
			reads.check(t, run, trace, &watches, checkStage)
			awaitOperator(t, run, "cache watches close before reviews finish", func() (bool, string) { return watches.Load() == 0, fmt.Sprint(watches.Load()) })
			checkStage(2)
			permit(true)
			checkStage(1)
			// A held, unexpired lease could merely be waiting for expiry.
			// Observe a fresh renewal after both watches have stopped.
			during, err := leases.Get(ctx, lock, metav1.GetOptions{})
			checkAPI(t, err)
			awaitOperator(t, run, "renewal during webhook drain", func() (bool, string) {
				live, err := leases.Get(ctx, lock, metav1.GetOptions{})
				checkAPI(t, err)
				if live.UID != before.UID || live.Spec.HolderIdentity == nil || *live.Spec.HolderIdentity != *holder ||
					live.Spec.RenewTime == nil || during.Spec.RenewTime == nil {
					t.Fatalf("lost ownership during webhook drain: %+v", live.Spec)
				}
				return live.ResourceVersion != during.ResourceVersion && live.Spec.RenewTime.Time.After(during.Spec.RenewTime.Time),
					"no renewal after controller cancellation"
			})
			checkStage(1)
			deny(false)
			run.stop(t)
			reads.verify(t, trace)
			released, err := leases.Get(ctx, lock, metav1.GetOptions{})
			checkAPI(t, err)
			if released.UID != before.UID || released.Spec.HolderIdentity == nil || *released.Spec.HolderIdentity != "" ||
				released.Spec.LeaseDurationSeconds == nil || *released.Spec.LeaseDurationSeconds != 1 {
				t.Fatalf("lease still held after the last review: %+v", released.Spec)
			}
		})
	}
}
