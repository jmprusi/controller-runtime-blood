package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Advance the next check explicitly so these state assertions do not depend
// on wall-clock timing, real network connections, or scheduling.
func TestCertificatePoolRefresh(t *testing.T) {
	dir := t.TempDir()
	ca, key := filepath.Join(dir, "leaf"), filepath.Join(dir, "key")
	replace := certificateFixture(t, ca, key)
	replace("team")
	opts := RunOptions{ClientCertFile: ca, ClientKeyFile: key, CAFile: ca, ReloadClientCertificate: true, ClientCertificateRefresh: time.Hour}
	open := func() *apiClient {
		cfg, err := opts.connection("https://api.test")
		if err != nil {
			t.Fatal(err)
		}
		client, err := newConfiguredClient(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(client.http.CloseIdleConnections)
		return client
	}
	old := open()
	opts.ClientCertificateRefresh = 50 * time.Millisecond
	if (Manager{}).keyFor(&Binding{api: old}, 0) == (Manager{}).keyFor(&Binding{api: open()}, 0) {
		t.Fatal("different refresh policies shared a feed")
	}
	p := old.http.Transport.(*certificatePool)
	initial := p.current()
	initial.connected = true
	initial.fingerprint = old.clientIdentity
	check := func(changed bool) {
		t.Helper()
		p.next = time.Time{}
		if (p.current() != initial) != changed {
			t.Fatal("incorrect generation selected")
		}
		select {
		case <-initial.retired:
			if !changed {
				t.Fatal("retired a valid in-use pool")
			}
		default:
			if changed {
				t.Fatal("retired generation never signaled watches")
			}
		}
	}
	check(false)
	replace("different-team")
	check(false)
	if err := os.WriteFile(key, []byte("incomplete"), 0600); err != nil {
		t.Fatal(err)
	}
	check(false)
	replace("team")
	if p.current() != initial {
		t.Fatal("hot path bypassed interval")
	}
	check(true)
	if p.identity.certificate.PrivateKey != nil {
		t.Fatal("obsolete private key retained")
	}
}

func TestCertificateRefreshOptions(t *testing.T) {
	for _, value := range []string{"49", "0", "+50", "-1", "1.5", "3600001", "4294967296"} {
		if _, err := parseCertificateRefresh(value); err == nil {
			t.Errorf("accepted %q", value)
		}
	}
	for _, value := range []string{"50", "3600000"} {
		if _, err := parseCertificateRefresh(value); err != nil {
			t.Fatal(err)
		}
	}
	for _, opts := range []RunOptions{
		{ClientCertificateRefresh: time.Second},
		{ClientCertificateRefresh: time.Second, ReloadClientCertificate: true},
		{ClientCertificateRefresh: -1, ReloadClientCertificate: true},
	} {
		if _, err := opts.connection("https://api.test"); err == nil {
			t.Fatal("accepted invalid refresh option")
		}
	}
}
