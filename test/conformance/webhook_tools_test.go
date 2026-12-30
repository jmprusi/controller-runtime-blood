package conformance

import (
	"crypto/tls"
	"io"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestWebhookTools(t *testing.T) {
	const (
		tools     = "--webhook-tools"
		started   = "/webhook/started"
		check     = "/webhook/check-message"
		media     = "application/json"
		discovery = "/apis/lab.example/v1"
	)
	checkStarted := func(t *testing.T, w webhook) {
		t.Helper()
		res, err := w.client.Get("https://" + w.address + started + "?value=" + privateMessage)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(res.Body, 4096))
		if err != nil || res.StatusCode != 200 || strings.TrimSpace(strings.Split(res.Header.Get("Content-Type"), ";")[0]) != media {
			t.Fatalf("started returned %d %q (%v)", res.StatusCode, res.Header.Get("Content-Type"), err)
		}
		checkClientJSON(t, raw, `{"started":true}`)
	}
	t.Run("disabled", func(t *testing.T) {
		w, _, _ := startWebhook(t)
		w.send(t, "GET", started, "", nil, "", 405)
		w.send(t, "POST", check, media, []byte("{}"), "", 404)
	})
	t.Run("standalone", func(t *testing.T) {
		w, _, _ := startWebhook(t, tools)
		checkStarted(t, w)
		checkClientJSON(t, w.send(t, "GET", started, "text/plain", nil, "", 200), `{"started":true}`)
		w.checkReviews(t)
		if resp := w.review(t, auditPath, admissionRequest("CREATE", greeting("kai", "1", "ok"))); resp["auditAnnotations"] == nil {
			t.Fatal("audit handler unavailable")
		}
		if resp := w.review(t, mutatePath, admissionRequest("CREATE", greeting("kai", "1", "ok"))); resp["allowed"] != true {
			t.Fatal("mutation handler unavailable")
		}
		for name, tc := range map[string]struct {
			value any
			valid bool
		}{
			"nonblank": {privateMessage, true}, "blank": {" \t\r\n", false}, "eighty": {strings.Repeat("🩸", 80), true},
			"eighty-one": {strings.Repeat("界", 81), false}, "null": {nil, false}, "number": {42, false}, "object": {object{}, false},
			"array": {[]string{"hello"}, false}, "boolean": {true, false},
		} {
			t.Run(name, func(t *testing.T) {
				body := webhookJSON(t, object{"message": tc.value, "extra": privateMessage})
				raw := w.send(t, "POST", check+"?x=1", media+"; charset=utf-8", body, "chunked", 200)
				want := `{"valid":false}`
				if tc.valid {
					want = `{"valid":true}`
				}
				checkClientJSON(t, raw, want)
			})
		}
		checkClientJSON(t, w.send(t, "POST", check, media, []byte(`{"Message":"case matters"}`), "", 200), `{"valid":false}`)
		for name, body := range map[string]string{
			"malformed": "{", "array": "[]", "null": "null", "string": `"value"`, "multiple": "{} {}",
			"duplicate": `{"message":"a","message":"b"}`, "escaped-duplicate": `{"message":"a","m\u0065ssage":"b"}`,
		} {
			t.Run("reject-"+name, func(t *testing.T) { w.send(t, "POST", check, media, []byte(body), "", 400) })
		}
		for _, path := range []string{started + "/", "/webhook//started", "/webhook/%73tarted", "/webhook/../webhook/started", "/webhook/x", "/Webhook/started"} {
			w.send(t, "GET", path, "", nil, "", 404)
		}
		for _, path := range []string{check + "/", "/webhook%2Fcheck-message", "/webhook/./check-message", "/webhook/unknown"} {
			w.send(t, "POST", path, media, []byte("{}"), "", 404)
		}
		w.send(t, "GET", started, "", []byte("x"), "", 400)
		w.send(t, "GET", started, "", []byte("x"), "chunked", 400)
		w.send(t, "GET", check, "", nil, "", 405)
		w.send(t, "POST", started, media, []byte("{}"), "", 405)
		w.send(t, "POST", check, "text/plain", []byte("{}"), "", 415)
		w.send(t, "POST", check, media, make([]byte, 3<<20+1), "100-continue", 413)
		checkStarted(t, w)
	})
	ca := newServiceCA(t, "tools")
	pair := ca.issue(t, 2, 0)
	for _, mode := range []string{"manager", "operator"} {
		t.Run(mode, func(t *testing.T) {
			l := loopback(t)
			metrics := l.Addr().String()
			l.Close()
			opts := []string{tools, metricsFlag + metrics}
			if mode == "operator" {
				opts = append(opts, strings.Fields(strings.TrimPrefix(electionArgs, devController+" --watch"))...)
			}
			a, addr := startServiceWebhook(t, mode, pair, opts...)
			cfg := &tls.Config{RootCAs: ca.roots, MinVersion: tls.VersionTLS13}
			w := webhook{addr, cfg, &http.Client{Transport: &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }, Timeout: 3 * time.Second}}
			held := a.expect("GET", discovery, nil)
			counts := map[webhookCount]int{}
			for _, p := range []string{validatePath, mutatePath, convertPath, auditPath, check, started, itemPattern, itemCurrent} {
				counts[webhookCount{p, "200"}] = 0
				counts[webhookCount{p, "500"}] = 0
			}
			checkWebhookMetrics(t, metrics, counts, nil)
			checkStarted(t, w)
			counts[webhookCount{started, "200"}]++
			if mode == "operator" {
				io.WriteString(held.ResponseWriter, greetingDiscovery)
				close(held.done)
				a.discover("/api/v1", coreDiscovery, greetings)
				held = a.leaseGet()
				checkStarted(t, w)
				counts[webhookCount{started, "200"}]++
			}
			w.send(t, "GET", "/healthz", "", nil, "", 200)
			w.send(t, "GET", started+"/", "", nil, "", 404)
			w.send(t, "GET", check, "", nil, "", 405)
			counts[webhookCount{check, "405"}]++
			w.send(t, "POST", check, media, []byte("null"), "", 400)
			counts[webhookCount{check, "400"}]++
			checkClientJSON(t, w.send(t, "POST", check, media, []byte(`{"message":"hello"}`), "", 200), `{"valid":true}`)
			counts[webhookCount{check, "200"}]++
			// Aggregate all captured names under the registered pattern.
			// Neither the requested path nor its query becomes a new label.
			for _, name := range []string{"a", "b", privateMessage} {
				w.send(t, "GET", itemPrefix+name+"?q="+privateMessage, "", nil, "", 200)
				counts[webhookCount{itemPattern, "200"}]++
			}
			webhookHead(t, w, itemCurrent, `{"current":true}`)
			counts[webhookCount{itemCurrent, "200"}]++
			w.send(t, "OPTIONS", itemCurrent, "", nil, "", 405)
			counts[webhookCount{itemCurrent, "405"}]++
			w.send(t, "DELETE", itemCurrent, "", nil, "", 200)
			counts[webhookCount{itemPattern, "200"}]++
			w.send(t, "PATCH", itemPrefix+privateMessage, media, []byte("null"), "", 400)
			counts[webhookCount{itemPattern, "400"}]++
			w.send(t, "GET", itemPrefix+"not%2Fvalid", "", nil, "", 404)
			_, finish := w.pendingWebhookBody(t, "PUT", itemPrefix+privateMessage, []byte(`{"message":"ok"}`))
			checkWebhookMetrics(t, metrics, counts, map[string]int{itemPattern: 1})
			checkClientJSON(t, finish(), `{"name":"`+privateMessage+`","method":"PUT","valid":true}`)
			counts[webhookCount{itemPattern, "200"}]++
			checkWebhookMetrics(t, metrics, counts, nil)
			stopManager(a, syscall.SIGTERM, held)
			w.checkClosed(t)
		})
	}
	for _, mode := range []string{"webhook", "manager", "operator"} {
		for name, options := range map[string][]string{"duplicate": {tools, tools}, "assigned": {tools + "=true"}} {
			t.Run("invalid-"+mode+"-"+name, func(t *testing.T) {
				a, _ := startServiceWebhook(t, mode, pair, options...)
				a.finish(true)
			})
		}
	}
	for mode, args := range map[string]string{"manager": devController, "operator": "dev"} {
		t.Run("invalid-"+mode+"-no-webhook", func(t *testing.T) {
			startRuntime(t, clientBinary(t), mode, args+" --watch "+tools, false).finish(true)
		})
	}
}
