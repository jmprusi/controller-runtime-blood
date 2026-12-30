package conformance

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// Server and client issuers are independent. None of the temporary client
// keys are passed as CLI values or propagated in the child's environment.
type testIdentity struct {
	leaf, chain, key []byte
}

func issueClientIdentity(t *testing.T, issuer serviceCA, signer crypto.Signer, format string, change func(*x509.Certificate)) testIdentity {
	t.Helper()
	now := time.Now()
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(100), Subject: pkix.Name{CommonName: "test-reader", Organization: []string{"fixture"}},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}
	if change != nil {
		change(cert)
	}
	leaf, err := x509.CreateCertificate(rand.Reader, cert, issuer.root, signer.Public(), issuer.key)
	if err != nil {
		t.Fatal(err)
	}
	var key []byte
	switch format {
	case "EC PRIVATE KEY":
		key, err = x509.MarshalECPrivateKey(signer.(*ecdsa.PrivateKey))
	case "RSA PRIVATE KEY":
		key = x509.MarshalPKCS1PrivateKey(signer.(*rsa.PrivateKey))
	default:
		key, err = x509.MarshalPKCS8PrivateKey(signer)
	}
	if err != nil {
		t.Fatal(err)
	}
	return testIdentity{leaf, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf}), pem.EncodeToMemory(&pem.Block{Type: format, Bytes: key})}
}

func TestClientCertificate(t *testing.T) {
	binary := clientBinary(t)
	const (
		get       = "client get " + personArgs + " --name=kai"
		discovery = "/apis/lab.example/v1"
		certFlag  = "--client-cert-file="
		keyFlag   = "--client-key-file="
		pkcs8     = "PRIVATE KEY"
	)
	issuer := newServiceCA(t, "test client CA")
	other := newServiceCA(t, "undesired CA")
	ec := serviceKey(t)
	valid := issueClientIdentity(t, issuer, ec, pkcs8, nil)
	var (
		server, caFlag       = clientChain(t, "127.0.0.1")
		wrongHost, wrongFlag = clientChain(t, "127.0.0.2")
	)
	serverCA, err := os.ReadFile(strings.TrimPrefix(caFlag, "--ca-file="))
	if err != nil {
		t.Fatal(err)
	}
	type attempts struct{ hellos, presented atomic.Int32 }
	start := func(t *testing.T, command, mode string, id testIdentity) (*reconcileAPI, *attempts) {
		t.Helper()
		counts := new(attempts)
		a := &reconcileAPI{root: people}
		home, credentials := t.TempDir(), t.TempDir()
		write := func(dir, name string, body []byte) string {
			t.Helper()
			path := filepath.Join(dir, name)
			if err := os.WriteFile(path, body, 0600); err != nil {
				t.Fatal(err)
			}
			return path
		}
		certPath, keyPath := write(credentials, "user.crt", id.chain), write(credentials, "user.key", id.key)
		caPath := write(home, "ca.pem", serverCA)
		token := write(home, "token", []byte(fixtureSecret))
		t.Cleanup(func() {
			if a.queueAPI == nil {
				return
			}
			for _, v := range []string{fixtureSecret, "PRIVATE KEY-----", base64.StdEncoding.EncodeToString(id.key), strings.Split(string(valid.key), "\n")[1]} {
				if v != "" && bytes.Contains(a.output, []byte(v)) {
					t.Error("credential material in output")
				}
			}
		})
		a.queueAPI = startScriptedEnv(t, binary, func(s *httptest.Server) ([]string, []string) {
			h2 := strings.Contains(command, "--http2")
			s.EnableHTTP2 = h2
			s.Config.ErrorLog = log.New(io.Discard, "", 0)
			s.TLS = &tls.Config{
				MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{server},
				ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: issuer.roots,
				GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { counts.hellos.Add(1); return nil, nil },
				VerifyPeerCertificate: func(raw [][]byte, _ [][]*x509.Certificate) error {
					if len(raw) > 0 {
						counts.presented.Add(1)
					}
					return nil
				},
			}
			// RequestClientCert accepts any presented identity, so a client
			// disclosing credentials to an unverified peer cannot pass silently.
			switch mode {
			case "no-alpn", "http1-only":
				s.EnableHTTP2 = false
				s.TLS.ClientAuth = tls.RequestClientCert
				// Return a per-connection config because httptest populates
				// NextProtos on a server with its default protocol settings.
				s.TLS.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
					counts.hellos.Add(1)
					cfg := s.TLS.Clone()
					cfg.GetConfigForClient = nil
					cfg.NextProtos = nil
					if mode == "http1-only" {
						cfg.NextProtos = []string{"http/1.1"}
					}
					return cfg, nil
				}
			case "not-requested":
				s.TLS.ClientAuth = tls.NoClientCert
			case "wrong-issuer":
				s.TLS.ClientAuth = tls.RequestClientCert
				s.TLS.ClientCAs = other.roots
			case "wrong-host":
				s.TLS.ClientAuth = tls.RequestClientCert
				s.TLS.Certificates = []tls.Certificate{wrongHost}
				caPath = strings.TrimPrefix(wrongFlag, "--ca-file=")
			case "untrusted":
				s.TLS.ClientAuth = tls.RequestClientCert
				caPath = other.path
			}
			handler := s.Config.Handler
			s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.TLS == nil || r.TLS.Version != tls.VersionTLS13 || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.PeerCertificates) == 0 || !bytes.Equal(r.TLS.PeerCertificates[0].Raw, id.leaf) {
					t.Error("request did not use the verified client identity")
				}
				if (r.ProtoMajor == 2) != h2 || len(r.Header.Values("Authorization")) != 0 {
					t.Error("wrong protocol or unexpected authorization header")
				}
				handler.ServeHTTP(w, r)
			})
			s.StartTLS()
			endpoint := s.URL
			flags := []string{"--ca-file=" + caPath, certFlag + certPath, keyFlag + keyPath}
			env := []string{"PATH=", "HOME=" + home, "KUBECONFIG=" + filepath.Join(home, "never-read")}
			switch mode {
			case "missing-cert":
				flags = []string{flags[0], flags[2]}
			case "missing-key":
				flags = flags[:2]
			case "no-server-ca":
				flags = flags[1:]
			case "duplicate-cert":
				flags = append(flags, flags[1])
			case "duplicate-key":
				flags = append(flags, flags[2])
			case "empty-cert":
				flags[1] = certFlag
			case "empty-key":
				flags[2] = keyFlag
			case "token":
				flags = append(flags, "--token-file="+token)
			case "plaintext":
				endpoint = strings.TrimPrefix(s.URL, "https://127.0.0.1:")
				flags = flags[1:]
			case "in-cluster":
				endpoint = mode
				if err := os.Rename(caPath, filepath.Join(home, "ca.crt")); err != nil {
					t.Fatal(err)
				}
				host, port, err := net.SplitHostPort(s.Listener.Addr().String())
				if err != nil {
					t.Fatal(err)
				}
				env = append(env, "KUBERNETES_SERVICE_HOST="+host, "KUBERNETES_SERVICE_PORT="+port)
				flags = append(flags[1:], "--service-account-dir="+home)
			}
			if strings.HasPrefix(mode, "cfg-") {
				endpoint = "kubeconfig"
				cluster := object{"server": s.URL, "certificate-authority": "ca.pem"}
				user := object{"client-certificate": "user.crt", "client-key": "user.key"}
				certData, keyData := base64.StdEncoding.EncodeToString(id.chain), base64.StdEncoding.EncodeToString(id.key)
				switch mode {
				case "cfg-embedded":
					user = object{"client-certificate-data": certData, "client-key-data": keyData}
				case "cfg-hybrid":
					delete(user, "client-key")
					user["client-key-data"] = keyData
				case "cfg-unpaired":
					delete(user, "client-certificate")
				case "cfg-data-unpaired":
					user = object{"client-certificate-data": certData}
				case "cfg-data-invalid":
					user = object{"client-certificate-data": certData, "client-key-data": fixtureSecret + "!"}
				case "cfg-double":
					user["client-certificate-data"], user["client-key-data"] = certData, keyData
				case "cfg-token":
					user["token"] = fixtureSecret
				case "cfg-token-file":
					user["tokenFile"] = token
				case "cfg-exec":
					user["exec"] = object{"command": "never-run"}
				}
				config := object{"apiVersion": "v1", "kind": "Config", "current-context": "dev",
					"contexts": []object{{"name": "dev", "context": object{"cluster": "api", "user": "demo"}}},
					"clusters": []object{{"name": "api", "cluster": cluster}},
					"users":    []object{{"name": "demo", "user": user}}}
				save := func(dir string, c object) string {
					data, err := json.Marshal(c)
					if err != nil {
						t.Fatal(err)
					}
					return write(dir, "config", data)
				}
				if mode == "cfg-merged" {
					users := object{"apiVersion": "v1", "kind": "Config", "users": config["users"]}
					delete(config, "users")
					flags = []string{"--kubeconfig-list=" + save(home, config) + ":" + save(credentials, users)}
				} else {
					cluster["certificate-authority"] = caPath
					flags = []string{"--kubeconfig=" + save(credentials, config)}
				}
				if mode == "cfg-cli" {
					flags = append(flags, certFlag+certPath, keyFlag+keyPath)
				}
			}
			fields := strings.Fields(command)
			args := append([]string{fields[0], endpoint}, fields[1:]...)
			return append(args, flags...), env
		})
		return a, counts
	}

	success := func(t *testing.T, cmd, mode string, id testIdentity) {
		t.Helper()
		a, c := start(t, cmd, mode, id)
		a.discover(discovery, groupDiscovery, people)
		a.get("kai").ok(ownerRoot("kai"))
		a.finish(false)
		want, _ := json.Marshal(ownerRoot("kai"))
		checkClientJSON(t, a.output, string(want))
		if c.presented.Load() == 0 {
			t.Fatal("missing TLS identity")
		}
	}
	for _, mode := range []string{"direct", "cfg-files", "cfg-embedded", "cfg-merged"} {
		t.Run(mode, func(t *testing.T) { success(t, get, mode, valid) })
	}
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	p384, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	_, ed, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for name, algorithm := range map[string]struct {
		signer crypto.Signer
		format string
	}{
		"p256-sec1": {ec, "EC PRIVATE KEY"}, "p384-pkcs8": {p384, pkcs8},
		"rsa-pkcs8": {rsaKey, pkcs8}, "rsa-pkcs1": {rsaKey, "RSA PRIVATE KEY"}, "ed25519-pkcs8": {ed, pkcs8},
	} {
		t.Run(name, func(t *testing.T) {
			success(t, get+" --http2", "direct", issueClientIdentity(t, issuer, algorithm.signer, algorithm.format, nil))
		})
	}
	intermediate := func(t *testing.T, usage []x509.ExtKeyUsage, expired bool) testIdentity {
		t.Helper()
		// The server only advertises the root. The client must send the
		// intermediate needed to verify the selected leaf.
		key := serviceKey(t)
		intermediate := issueClientIdentity(t, issuer, key, pkcs8, func(c *x509.Certificate) {
			c.SerialNumber = big.NewInt(9)
			c.Subject = pkix.Name{CommonName: "intermediate client CA"}
			c.IsCA = true
			c.KeyUsage = x509.KeyUsageCertSign
			c.ExtKeyUsage = usage
			if expired {
				c.NotAfter = time.Now().Add(-time.Minute)
			}
		})
		ca, err := x509.ParseCertificate(intermediate.leaf)
		if err != nil {
			t.Fatal(err)
		}
		id := issueClientIdentity(t, serviceCA{root: ca, key: key}, ec, pkcs8, nil)
		id.chain = append(id.chain, intermediate.chain...)
		return id
	}
	t.Run("intermediate", func(t *testing.T) {
		success(t, get, "cfg-embedded", intermediate(t, nil, false))
	})
	t.Run("manager-lease", func(t *testing.T) {
		const flags = electionArgs + " " + ownerController + " --cache --share-informers --http2 --retry-period=7"
		a, _ := start(t, "manager "+flags, "direct", valid)
		for range 2 {
			a.discover(discovery, groupDiscovery, people)
		}
		a.leaseGet().reject(404)
		create, lease := a.leaseWrite("", "lease-1", 15, 0, "")
		create.reply(exchange{status: 201, response: lease})
		// Controllers using the same identity share one feed while their
		// leader election and reconciliation calls retain that identity.
		stream := a.leaderWatch()
		p := repairTarget("dev")
		stream.sendEvent("ADDED", p)
		a.patch("kai", "2", object{key: privateMessage}).ok(p)
		stopManager(a, syscall.SIGTERM, stream)
	})
	for _, mode := range []string{"direct", "cfg-merged"} {
		t.Run("manager-"+mode, func(t *testing.T) {
			command := "manager " + devController + sharedFlags
			if mode == "cfg-merged" {
				command += " --http2"
			}
			a, _ := start(t, command, mode, valid)
			a.discover(discovery, groupDiscovery, people)
			stream := a.leaderWatch()
			p := repairTarget("dev")
			stream.sendEvent("ADDED", p)
			a.patch("kai", "2", object{key: privateMessage}).ok(p)
			stopManager(a, syscall.SIGTERM, stream)
		})
	}
	for _, mode := range []string{"not-requested", "wrong-issuer", "untrusted", "wrong-host", "no-alpn", "http1-only"} {
		t.Run("reject-"+mode, func(t *testing.T) {
			command := get
			if mode == "no-alpn" || mode == "http1-only" {
				command += " --http2"
			}
			a, c := start(t, command, mode, valid)
			a.finish(true)
			if c.hellos.Load() == 0 || c.presented.Load() != 0 {
				t.Fatalf("handshakes %d, credentials presented %d", c.hellos.Load(), c.presented.Load())
			}
		})
	}
	reject := func(t *testing.T, mode string, id testIdentity) {
		t.Helper()
		a, c := start(t, get, mode, id)
		a.finish(true)
		if c.hellos.Load() != 0 {
			t.Fatal("invalid credentials reached server")
		}
	}
	t.Run("invalid-intermediate-eku", func(t *testing.T) {
		reject(t, "direct", intermediate(t, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, false))
	})
	t.Run("expired-intermediate", func(t *testing.T) {
		reject(t, "direct", intermediate(t, nil, true))
	})
	t.Run("duplicate-issuer", func(t *testing.T) {
		root := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: issuer.root.Raw})
		repeated := valid
		repeated.chain = bytes.Join([][]byte{valid.chain, root, root}, nil)
		reject(t, "direct", repeated)
	})
	for _, mode := range []string{
		"missing-cert", "missing-key", "empty-cert", "empty-key", "duplicate-cert", "duplicate-key", "no-server-ca", "token", "plaintext", "in-cluster",
		"cfg-unpaired", "cfg-hybrid", "cfg-data-unpaired", "cfg-data-invalid", "cfg-double", "cfg-token", "cfg-token-file", "cfg-exec", "cfg-cli",
	} {
		t.Run("invalid-"+mode, func(t *testing.T) { reject(t, mode, valid) })
	}
	for name, change := range map[string]func(*x509.Certificate){
		"expired":     func(c *x509.Certificate) { c.NotAfter = time.Now().Add(-time.Minute) },
		"future":      func(c *x509.Certificate) { c.NotBefore = time.Now().Add(time.Minute) },
		"wrong-eku":   func(c *x509.Certificate) { c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth} },
		"any-eku":     func(c *x509.Certificate) { c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageAny} },
		"non-signing": func(c *x509.Certificate) { c.KeyUsage = x509.KeyUsageKeyEncipherment },
		"cert-sign":   func(c *x509.Certificate) { c.KeyUsage |= x509.KeyUsageCertSign },
		"ca-leaf":     func(c *x509.Certificate) { c.IsCA = true },
	} {
		t.Run("invalid-"+name, func(t *testing.T) { reject(t, "direct", issueClientIdentity(t, issuer, ec, pkcs8, change)) })
	}
	second := issueClientIdentity(t, issuer, serviceKey(t), pkcs8, nil)
	large := func(data []byte) []byte {
		return bytes.Join([][]byte{data, bytes.Repeat([]byte{'\n'}, (1<<20)+1-len(data))}, nil)
	}
	for name, id := range map[string]testIdentity{
		"wrong-pair": {chain: valid.chain, key: second.key},
		"non-chain":  {chain: bytes.Join([][]byte{valid.chain, second.chain}, nil), key: valid.key},
		"bad-cert":   {chain: []byte(fixtureSecret), key: valid.key},
		"bad-key":    {chain: valid.chain, key: []byte(fixtureSecret)},
		"extra-key":  {chain: valid.chain, key: bytes.Join([][]byte{valid.key, second.key}, nil)},
		"large-cert": {chain: large(valid.chain), key: valid.key},
		"large-key":  {chain: valid.chain, key: large(valid.key)},
	} {
		t.Run("invalid-"+name, func(t *testing.T) { reject(t, "direct", id) })
		if name == "wrong-pair" || name == "large-key" || name == "large-cert" {
			t.Run("invalid-embedded-"+name, func(t *testing.T) { reject(t, "cfg-embedded", id) })
		}
	}
}
