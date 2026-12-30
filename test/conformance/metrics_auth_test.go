package conformance

import (
	"bytes"
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TokenReview authenticates the scraper. The controller's rotating credential
// authenticates both review POSTs and must never be copied into their bodies.
func TestMetricsAuthFilter(t *testing.T) {
	binary := clientBinary(t)
	const (
		filter    = " --metrics-auth-filter"
		discovery = "/apis/lab.example/v1"
		tokenAPI  = "authentication.k8s.io/v1"
		accessAPI = "authorization.k8s.io/v1"
		token     = "scraper.~+/_-A12=="
		secret    = "private-auth-result"
		bearer    = "Bearer " + token
	)
	issuer := newServiceCA(t, "scraper")
	pair := issuer.issue(t, 2, 0)
	tlsFlags := " --metrics-tls-cert-file=" + pair.cert + " --metrics-tls-key-file=" + pair.key
	noLeaks := func(t *testing.T, body []byte) {
		t.Helper()
		for _, s := range []string{token, secret, fixtureSecret} {
			if bytes.Contains(body, []byte(s)) {
				t.Fatal("exposed credential or private review fields")
			}
		}
	}
	type reply struct {
		code   int
		header http.Header
		body   []byte
		err    error
	}
	type finish func(int)
	type fixture struct {
		*accountAPI
		call   func(method, path string, auth ...string) finish
		held   request
		probes string
	}
	start := func(t *testing.T, mode string, extraPaths ...string) fixture {
		operator := mode == "operator"
		t.Helper()
		apiCert, ca := clientChain(t, "127.0.0.1")
		a := &accountAPI{reconcileAPI: &reconcileAPI{}, dir: t.TempDir()}
		scrapeTLS := &tls.Config{RootCAs: issuer.roots, MinVersion: tls.VersionTLS13}
		t.Cleanup(func() {
			if a.queueAPI != nil {
				noLeaks(t, a.output)
			}
		})
		var metrics, probes string
		a.queueAPI = startScripted(t, binary, func(s *httptest.Server) []string {
			command, args := "manager", devController
			protocol := "default"
			if operator {
				command, args, protocol = "operator", "dev --http2", "h2"
			}
			credentials := []string{ca}
			if mode == "mtls" {
				// Require independent identities in each direction. Client TLS
				// authenticates the connection but does not replace the review.
				scrapers := newServiceCA(t, "monitoring-clients")
				scraper := issueClientIdentity(t, scrapers, serviceKey(t), "PRIVATE KEY", nil)
				client, err := tls.X509KeyPair(scraper.chain, scraper.key)
				if err != nil {
					t.Fatal(err)
				}
				scrapeTLS.Certificates = []tls.Certificate{client}
				args += " --metrics-client-ca-file=" + scrapers.path
				controllers := newServiceCA(t, "controller-clients")
				id := issueClientIdentity(t, controllers, serviceKey(t), "PRIVATE KEY", nil)
				if err := os.WriteFile(a.dir+"/cert", id.chain, 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(a.dir+"/key", id.key, 0600); err != nil {
					t.Fatal(err)
				}
				credentials = append(credentials, "--client-cert-file="+a.dir+"/cert", "--client-key-file="+a.dir+"/key")
				s.TLS = &tls.Config{Certificates: []tls.Certificate{apiCert}, MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: controllers.roots}
				h := s.Config.Handler
				s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if len(r.Header.Values("Authorization")) != 0 || !bytes.Equal(r.TLS.PeerCertificates[0].Raw, id.leaf) {
						t.Error("wrong identity on review or discovery")
					}
					h.ServeHTTP(w, r)
				})
				s.StartTLS()
			} else {
				a.rotate(t)
				credentials = append(credentials, "--token-file="+a.dir+"/token")
				startProtocolServer(t, s, apiCert, protocol)
			}
			m, p := loopback(t), loopback(t)
			metrics, probes = m.Addr().String(), p.Addr().String()
			m.Close()
			p.Close()
			flags := args + " --watch " + metricsFlag + metrics + " " + probeFlag + probes + filter + tlsFlags
			for _, path := range extraPaths {
				flags += " " + metricsInfoFlag + path
			}
			return append(append([]string{command, s.URL}, strings.Fields(flags)...), credentials...)
		})
		// Keep the main controller in discovery. A scrape must use a separate
		// request, with no REST discovery for either review endpoint.
		held := a.expect("GET", discovery, nil)
		call := func(method, path string, auth ...string) finish {
			t.Helper()
			c := http.Client{
				Transport: &http.Transport{TLSClientConfig: scrapeTLS, DisableKeepAlives: true},
				Timeout:   5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			}
			req, err := http.NewRequestWithContext(t.Context(), method, "https://"+metrics+path, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, v := range auth {
				req.Header.Add("Authorization", v)
			}
			result := make(chan reply, 1)
			go func() {
				res, err := c.Do(req)
				if err != nil {
					result <- reply{err: err}
					return
				}
				defer res.Body.Close()
				data, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
				result <- reply{res.StatusCode, res.Header, data, err}
			}()
			return func(want int) {
				t.Helper()
				select {
				case r := <-a.requests:
					t.Fatalf("unexpected %s %s", r.Method, r.URL)
				case res := <-result:
					noLeaks(t, res.body)
					for _, values := range res.header {
						noLeaks(t, []byte(strings.Join(values, " ")))
					}
					if res.err != nil || res.code != want {
						t.Fatalf("metrics response %d, %v; want %d", res.code, res.err, want)
					}
					// The controller's discovery is still waiting for headers.
					// Scrape authorization must not count its own review calls.
					if bytes.Contains(res.body, []byte("rest_client_requests_total")) {
						t.Fatal("review traffic appeared in REST client metrics")
					}
					if want == 200 {
						if route, _, _ := strings.Cut(path, "?"); route != "/metrics" {
							checkMetricsInfo(t, route, res.header, res.body)
							return
						}
						name := "dev-sync"
						if operator {
							name = "greetings"
						}
						metricsResponse{body: res.body}.parse(t, map[string]runtimeCounts{name: {workers: 1}}, true)
						return
					}
					if bytes.Contains(res.body, []byte("mirror_")) || bytes.Contains(res.body, []byte("controller_runtime_")) || bytes.Contains(res.body, []byte(metricsInfoJSON)) {
						t.Fatal("metrics or handler data exposed on a rejected request")
					}
					if want == 401 || want == 403 || want == 500 {
						if res.header.Get("Cache-Control") != "no-store" {
							t.Fatal("review failure may be cached")
						}
						if want == 401 && res.header.Get("WWW-Authenticate") != "Bearer" {
							t.Fatal("missing bearer challenge")
						}
					}
				}
			}
		}
		return fixture{a, call, held, probes}
	}
	tokenRequest := func(f fixture) request {
		f.t.Helper()
		return operatorMutation(f.reconcileAPI, "POST", "/apis/"+tokenAPI+"/tokenreviews", object{"apiVersion": tokenAPI, "kind": "TokenReview", "spec": object{"token": token}})
	}
	user := object{"username": secret, "uid": "fixture-uid", "groups": []string{"system:authenticated", "monitoring"}, "extra": object{"example.test/team": []string{"primary", "other"}}}
	accessForPath := func(f fixture, full bool, path string) request {
		f.t.Helper()
		spec := object{"user": secret, "nonResourceAttributes": object{"verb": "get", "path": path}}
		if full {
			for _, k := range []string{"uid", "groups", "extra"} {
				spec[k] = user[k]
			}
		}
		return operatorMutation(f.reconcileAPI, "POST", "/apis/"+accessAPI+"/subjectaccessreviews", object{"apiVersion": accessAPI, "kind": "SubjectAccessReview", "spec": spec})
	}
	accessRequest := func(f fixture, full bool) request {
		f.t.Helper()
		return accessForPath(f, full, "/metrics")
	}
	tokenReview := func(status object) object {
		return object{"apiVersion": tokenAPI, "kind": "TokenReview", "status": status}
	}
	authenticated := tokenReview(object{"authenticated": true, "user": user})
	accessReview := func(status object) object {
		return object{"apiVersion": accessAPI, "kind": "SubjectAccessReview", "status": status}
	}
	allowed := accessReview(object{"allowed": true, "reason": secret})
	for _, mode := range []string{"manager", "operator", "mtls"} {
		t.Run("extra-handler-permissions-"+mode, func(t *testing.T) {
			const info, private = "/debug/info", "/debug/private"
			f := start(t, mode, info, private)
			checkProbe(t, f.probes, "GET", info, 404)
			f.call("GET", info)(401)
			f.call("POST", info, bearer)(405)
			f.call("GET", info+"/", bearer)(404)
			f.call("GET", "/debug/%69nfo", bearer)(404)
			// A grant on /metrics cannot authorize another route. Recheck
			// even the same route as permissions change for this user.
			for _, tc := range []struct {
				path string
				code int
			}{{"/metrics", 200}, {info, 403}, {info, 200}, {private, 403}, {"/metrics", 403}} {
				done := f.call("GET", tc.path+"?ignored="+secret, bearer)
				tokenRequest(f).ok(authenticated)
				accessForPath(f, true, tc.path).ok(accessReview(object{"allowed": tc.code == 200, "reason": secret}))
				done(tc.code)
			}
			stopManager(f.reconcileAPI, syscall.SIGTERM, f.held)
		})
	}
	t.Run("operator-no-caching-rotated-token-h2", func(t *testing.T) {
		f := start(t, "operator")
		for _, auth := range []string{"bEaReR   " + token, bearer} {
			f.rotate(t)
			done := f.call("GET", "/metrics?query=ignored", auth)
			r := tokenRequest(f)
			f.rotate(t)
			r.reply(exchange{status: 201, response: authenticated})
			accessRequest(f, true).ok(allowed)
			done(200)
		}
		stopManager(f.reconcileAPI, syscall.SIGTERM, f.held)
	})
	t.Run("independent-client-certificates-and-bearer", func(t *testing.T) {
		f := start(t, "mtls")
		f.call("GET", "/metrics")(401)
		done := f.call("GET", "/metrics", bearer)
		tokenRequest(f).ok(authenticated)
		accessRequest(f, true).ok(allowed)
		done(200)
		stopManager(f.reconcileAPI, syscall.SIGTERM, f.held)
	})
	t.Run("headers-and-routing", func(t *testing.T) {
		f := start(t, "manager")
		f.call("GET", "/healthz", bearer)(404)
		f.call("POST", "/metrics", bearer)(405)
		for _, headers := range [][]string{nil, {""}, {"Basic " + token}, {"Bearer "}, {"Bearer token token"}, {bearer, bearer}, {bearer + ",other"}, {"Bearer bad=token"}, {"Bearer " + strings.Repeat("x", 8193)}} {
			f.call("GET", "/metrics", headers...)(401)
		}
		checkProbe(t, f.probes, "GET", "/healthz", 200)
		checkProbe(t, f.probes, "GET", "/metrics", 404)
		stopManager(f.reconcileAPI, syscall.SIGTERM, f.held)
	})
	t.Run("minimal-user-denied-then-allowed", func(t *testing.T) {
		f := start(t, "manager")
		for _, code := range []int{403, 200} {
			done := f.call("GET", "/metrics", bearer)
			tokenRequest(f).ok(tokenReview(object{"authenticated": true, "user": object{"username": secret, "groups": []string{}, "extra": object{}}}))
			accessRequest(f, false).reply(exchange{status: 201, response: accessReview(object{"allowed": code == 200, "denied": code == 403, "reason": secret})})
			done(code)
		}
		stopManager(f.reconcileAPI, syscall.SIGTERM, f.held)
	})
	for name, tc := range map[string]struct {
		access bool
		http   int
		reply  object
		want   int
	}{
		"unauthenticated":          {false, 200, tokenReview(object{"authenticated": false}), 401},
		"unauthenticated-omitted":  {false, 200, tokenReview(object{}), 401},
		"token-http":               {false, 403, authenticated, 500},
		"token-wrong-http-success": {false, 202, authenticated, 500},
		"token-wrong-version":      {false, 200, object{"apiVersion": "v1", "kind": "TokenReview", "status": authenticated["status"]}, 500},
		"token-error":              {false, 200, tokenReview(object{"error": secret, "authenticated": true, "user": user}), 500},
		"token-wrong-bool":         {false, 200, tokenReview(object{"authenticated": "true", "user": user}), 500},
		"token-missing-username":   {false, 200, tokenReview(object{"authenticated": true, "user": object{"uid": "123"}}), 500},
		"token-bad-groups":         {false, 200, tokenReview(object{"authenticated": true, "user": object{"username": secret, "groups": []int{1}}}), 500},
		"token-bad-extra":          {false, 200, tokenReview(object{"authenticated": true, "user": object{"username": secret, "extra": object{"scope": "x"}}}), 500},
		"token-missing-status":     {false, 200, object{"apiVersion": tokenAPI, "kind": "TokenReview"}, 500},
		"access-http":              {true, 401, allowed, 500},
		"access-wrong-kind":        {true, 200, object{"apiVersion": accessAPI, "kind": "Other", "status": allowed["status"]}, 500},
		"access-denied":            {true, 200, accessReview(object{"allowed": false, "reason": secret}), 403},
		"access-conflict":          {true, 200, accessReview(object{"allowed": true, "denied": true}), 500},
		"access-evaluation-error":  {true, 200, accessReview(object{"allowed": true, "evaluationError": secret}), 500},
		"access-missing-bool":      {true, 200, accessReview(object{}), 500},
		"access-wrong-bool":        {true, 200, accessReview(object{"allowed": "true"}), 500},
		"access-oversize":          {true, 200, accessReview(object{"allowed": true, "reason": strings.Repeat("x", 262145)}), 500},
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, "manager")
			done := f.call("GET", "/metrics", bearer)
			r := tokenRequest(f)
			if tc.access {
				r.ok(authenticated)
				r = accessRequest(f, true)
			}
			r.reply(exchange{status: tc.http, response: tc.reply})
			done(tc.want)
			stopManager(f.reconcileAPI, syscall.SIGTERM, f.held)
		})
	}
	t.Run("shared-budget", func(t *testing.T) {
		t.Parallel()
		f := start(t, "manager")
		done := f.call("GET", "/metrics", bearer)
		r := tokenRequest(f)
		begin := time.Now()
		time.Sleep(1400 * time.Millisecond)
		r.ok(authenticated)
		access := accessRequest(f, true)
		checkProbe(t, f.probes, "GET", "/healthz", 200)
		done(500)
		if elapsed := time.Since(begin); elapsed < 2500*time.Millisecond || elapsed > 3900*time.Millisecond {
			t.Fatalf("combined review duration %s", elapsed)
		}
		disconnected(t, access)
		stopManager(f.reconcileAPI, syscall.SIGTERM, f.held)
	})
	t.Run("cancel-pending-review", func(t *testing.T) {
		f := start(t, "manager")
		f.call("GET", "/metrics", bearer)
		tokenRequest(f).ok(authenticated)
		held := accessRequest(f, true)
		begin := time.Now()
		stopManager(f.reconcileAPI, syscall.SIGTERM, f.held, held)
		if elapsed := time.Since(begin); elapsed >= 2300*time.Millisecond {
			t.Fatalf("blocked on review during shutdown for %s", elapsed)
		}
	})
	slot := loopback(t)
	bind := " " + metricsFlag + slot.Addr().String()
	slot.Close()
	for name, flags := range map[string]string{
		"plaintext-api":     bind + tlsFlags + filter,
		"plaintext-metrics": bind + filter,
		"disabled-metrics":  filter,
		"duplicate":         bind + tlsFlags + filter + filter,
		"assigned":          bind + tlsFlags + filter + "=true",
	} {
		t.Run("reject-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", devController+" --watch"+flags, name != "plaintext-api").finish(true)
		})
	}
}
