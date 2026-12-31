package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/certwatcher"
	watchmetrics "sigs.k8s.io/controller-runtime/pkg/certwatcher/metrics"
)

type servingReport struct {
	Phase    string `json:"phase"`
	OK       bool   `json:"ok"`
	Leaf     string `json:"leaf"`
	Calls    int    `json:"calls"`
	Last     string `json:"last"`
	Election bool   `json:"election"`
}

type servingStep func(string) (servingReport, error)
type servingRun func(context.Context, string, string, func(servingStep) error) error

func servingFingerprint(leaf []byte) string {
	digest := sha256.Sum256(leaf)
	return hex.EncodeToString(digest[:])
}

type servingPair struct {
	cert, key []byte
	leaf      string
}

// Both short-lived server identities are valid for the same loopback IP.
// Trust only this test's CA, even when checking retention after a bad reload.
func servingPairs(t *testing.T) (*x509.CertPool, []byte, servingPair, servingPair) {
	t.Helper()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	check(err)
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "local watcher CA"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, caKey.Public(), caKey)
	check(err)
	root, err := x509.ParseCertificate(der)
	check(err)
	roots := x509.NewCertPool()
	roots.AddCert(root)
	issue := func(serial int64) servingPair {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		check(err)
		leaf := &x509.Certificate{
			SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: "local watcher"},
			NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}
		cert, err := x509.CreateCertificate(rand.Reader, leaf, root, key.Public(), caKey)
		check(err)
		pk, err := x509.MarshalPKCS8PrivateKey(key)
		check(err)
		return servingPair{pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pk}), servingFingerprint(cert)}
	}
	return roots, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), issue(2), issue(3)
}

func replaceServingFile(dir, name string, data []byte) error {
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path+".next", data, 0600); err != nil {
		return err
	}
	return os.Rename(path+".next", path)
}

func inspectServingPeer(ctx context.Context, address string, roots *x509.CertPool, leaf string, chainSize int) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	dialer := tls.Dialer{Config: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13, NextProtos: []string{"http/1.1"}}}
	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return err
	}
	defer conn.Close()
	certs := conn.(*tls.Conn).ConnectionState().PeerCertificates
	if len(certs) != chainSize || servingFingerprint(certs[0].Raw) != leaf {
		return errors.New("handshake served unexpected certificate chain")
	}
	return nil
}

// The same driver runs both implementations. Each step completes before
// touching either file again, including a new, independently verified TLS
// handshake. An invalid pair must fail the read, not the next handshake.
func checkServingWatcher(t *testing.T, run servingRun) {
	t.Helper()
	dir := t.TempDir()
	roots, ca, a, b := servingPairs(t)
	for name, data := range map[string][]byte{"server.crt": a.cert, "server.key": a.key, "wrong.key": b.key} {
		if err := replaceServingFile(dir, name, data); err != nil {
			t.Fatal(err)
		}
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	invalid := []byte("malformed fixture\n")
	err = run(ctx, dir, address, func(step servingStep) error {
		for _, tc := range []struct {
			phase        string
			cert, key    []byte // nil means leave the current path untouched
			ok           bool
			leaf         string
			calls, chain int
		}{
			{"register", nil, nil, true, a.leaf, 1, 1},
			{"unchanged", nil, nil, true, a.leaf, 1, 1},
			// Only the first DER and the exact key PEM participate in
			// deduplication: the new CA stays invisible until the key differs.
			{"chain", bytes.Join([][]byte{a.cert, ca}, nil), nil, true, a.leaf, 1, 1},
			{"key-pem", bytes.Join([][]byte{a.cert, ca}, nil), append(bytes.Clone(a.key), '\n'), true, a.leaf, 2, 2},
			{"bad-cert", invalid, nil, false, a.leaf, 2, 2},
			{"bad-key", b.cert, invalid, false, a.leaf, 2, 2},
			{"mismatch", nil, a.key, false, a.leaf, 2, 2},
			{"replace", nil, b.key, true, b.leaf, 3, 1},
			{"start", nil, nil, true, b.leaf, 3, 1},
			{"poll-failure", a.cert, nil, false, b.leaf, 3, 1},
			{"recover", nil, a.key, true, a.leaf, 4, 1},
			{"cancel", nil, nil, true, a.leaf, 4, 1},
			{"frozen", b.cert, b.key, true, a.leaf, 4, 1},
		} {
			if tc.cert != nil {
				if err := replaceServingFile(dir, "server.crt", tc.cert); err != nil {
					return err
				}
			}
			if tc.key != nil {
				if err := replaceServingFile(dir, "server.key", tc.key); err != nil {
					return err
				}
			}
			got, err := step(tc.phase)
			if err != nil {
				return fmt.Errorf("%s: %w", tc.phase, err)
			}
			want := servingReport{Phase: tc.phase, OK: tc.ok, Leaf: tc.leaf, Calls: tc.calls, Last: tc.leaf}
			if got != want {
				return fmt.Errorf("%s: unexpected watcher state (ok %v, callbacks %d, election %v, leaf matches %v, callback matches %v)", tc.phase, got.OK, got.Calls, got.Election, got.Leaf == tc.leaf, got.Last == tc.leaf)
			}
			if err := inspectServingPeer(ctx, address, roots, tc.leaf, tc.chain); err != nil {
				return fmt.Errorf("%s: %w", tc.phase, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Start the TLS endpoint separately. Neither the listener nor its clients
// call ReadCertificate, so recovery after a rename requires the watcher.
func serveWatcherTLS(ctx context.Context, address string, watcher *certwatcher.CertWatcher) (func(), error) {
	listener, err := net.Listen("tcp4", address)
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{GetCertificate: watcher.GetCertificate, MinVersion: tls.VersionTLS13, NextProtos: []string{"http/1.1"}}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			raw, err := listener.Accept()
			if err != nil {
				return
			}
			conn := tls.Server(raw, cfg)
			_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
			_ = conn.HandshakeContext(ctx)
			_ = conn.Close()
		}
	}()
	return func() { cancel(); _ = listener.Close(); <-done }, nil
}

func TestServingWatcherUpstream(t *testing.T) {
	checkServingWatcher(t, runServingWatcher)
}

func runServingWatcher(ctx context.Context, dir, address string, drive func(servingStep) error) error {
	cert := filepath.Join(dir, "server.crt")
	key := filepath.Join(dir, "server.key")
	if _, err := certwatcher.New(cert, filepath.Join(dir, "wrong.key")); err == nil {
		return errors.New("initial mismatched pair accepted")
	}
	watcher, err := certwatcher.New(cert, key)
	if err != nil {
		return err
	}
	const interval = 50 * time.Millisecond
	watcher.WithWatchInterval(interval)
	// Keep this test nonparallel. These public, process-wide counters are
	// barriers only: verify that a read (or failed read) actually ran in
	// the background, without calling ReadCertificate from the test.
	reads := func(failed bool) float64 {
		counter := watchmetrics.ReadCertificateTotal
		if failed {
			counter = watchmetrics.ReadCertificateErrors
		}
		var m dto.Metric
		if err := counter.Write(&m); err != nil {
			return -1
		}
		return m.GetCounter().GetValue()
	}
	until := func(ready func() bool) error {
		return wait.PollUntilContextTimeout(ctx, 2*time.Millisecond, 3*time.Second, true, func(context.Context) (bool, error) { return ready(), nil })
	}
	watchCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	started, stopped := false, false
	start := func() error {
		before := reads(false)
		started = true
		go func() { done <- watcher.Start(watchCtx) }()
		return until(func() bool { return reads(false) > before })
	}
	stop := func() error {
		if stopped {
			return nil
		}
		// New has already opened an fsnotify watcher. Even a failed
		// assertion before the planned start needs Start's cleanup path.
		if !started {
			_ = start()
		}
		stopped = true
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(2 * time.Second):
			return errors.New("Start did not stop on cancellation")
		}
	}
	defer stop()
	stopServer, err := serveWatcherTLS(ctx, address, watcher)
	if err != nil {
		return err
	}
	defer stopServer()
	var mu sync.Mutex
	calls, last := 0, ""
	// The initial invocation is under the upstream write lock; subsequent
	// invocations are asynchronous. Never reenter the watcher from here.
	watcher.RegisterCallback(func(cert tls.Certificate) {
		mu.Lock()
		defer mu.Unlock()
		calls++
		last = servingFingerprint(cert.Certificate[0])
	})
	observed := func() (int, string) {
		mu.Lock()
		defer mu.Unlock()
		return calls, last
	}
	waitCalls := func(n int) error { return until(func() bool { count, _ := observed(); return count >= n }) }
	return drive(func(phase string) (servingReport, error) {
		report := servingReport{Phase: phase, OK: true, Election: watcher.NeedLeaderElection()}
		switch phase {
		case "register":
			// No wait here: registration itself must invoke the callback.
		case "start":
			if err := start(); err != nil {
				return report, err
			}
		case "poll-failure":
			before := reads(true)
			if err := until(func() bool { return reads(true) > before }); err != nil {
				return report, err
			}
			report.OK = false
		case "recover":
			if err := waitCalls(4); err != nil {
				return report, err
			}
		case "cancel":
			if err := stop(); err != nil {
				return report, err
			}
		case "frozen":
			// No read should occur after cancellation. Periodic refresh
			// would observe this valid replacement in the allotted time.
			select {
			case <-ctx.Done():
				return report, ctx.Err()
			case <-time.After(3 * interval):
			}
		default:
			report.OK = watcher.ReadCertificate() == nil
			if phase == "key-pem" || phase == "replace" {
				n := 2
				if phase == "replace" {
					n = 3
				}
				if err := waitCalls(n); err != nil {
					return report, err
				}
			}
		}
		active, err := watcher.GetCertificate(nil)
		if err != nil || active == nil || len(active.Certificate) == 0 {
			return report, errors.New("active serving identity unavailable")
		}
		report.Leaf = servingFingerprint(active.Certificate[0])
		report.Calls, report.Last = observed()
		return report, nil
	})
}
