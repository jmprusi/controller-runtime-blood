package conformance

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
)

const metricsInfoFlag = "--metrics-info-path="
const metricsInfoJSON = `{"runtime":"controller","status":"ok"}`

func checkMetricsInfo(t *testing.T, path string, header http.Header, body []byte) {
	t.Helper()
	for _, values := range header {
		if strings.Contains(strings.Join(values, " "), fixtureSecret) {
			t.Fatal("info header reflected credentials")
		}
	}
	if header.Get("Content-Type") != "application/json" || header.Get("Cache-Control") != "no-store" || header.Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("%s: wrong media, cache or content sniffing headers", path)
	}
	if !bytes.Equal(body, []byte(metricsInfoJSON)) {
		t.Fatalf("%s: wrong JSON response", path)
	}
}

func TestMetricsExtraHandlers(t *testing.T) {
	binary := clientBinary(t)
	const (
		run       = devController + " --watch"
		discovery = "/apis/lab.example/v1"
		first     = "/debug/info"
		second    = "/debug/nested/Info.v2"
	)
	t.Run("default", func(t *testing.T) {
		a, probes, metrics := observedManager(t, binary, run, false)
		held := a.expect("GET", discovery, nil)
		checkProbe(t, metrics, "GET", first, 404)
		checkProbe(t, probes, "GET", first, 404)
		stopManager(a, syscall.SIGTERM, held)
	})
	for _, mode := range []string{"dedicated", "shared", "shared-compat"} {
		t.Run(mode, func(t *testing.T) {
			shared := mode != "dedicated"
			args := run + " " + metricsInfoFlag + first + " " + metricsInfoFlag + second
			if mode == "shared-compat" {
				args += " --probe-compat --liveness-endpoint-name=/debug/live"
			}
			a, probes, metrics := observedManager(t, binary, args, shared)
			a.discover(discovery, groupDiscovery, people)
			page := a.page("")
			for _, path := range []string{first, second} {
				headers, body := probeWire(t, metrics, "GET", path+"?token="+fixtureSecret, "Authorization: Bearer "+fixtureSecret+"\r\n", "", 200)
				checkMetricsInfo(t, path, headers, []byte(body))
				for _, method := range []string{"HEAD", "POST", "OPTIONS"} {
					headers, _ := probeWire(t, metrics, method, path, "", "", 405)
					if headers.Get("Allow") != "GET" {
						t.Fatalf("%s: allowed methods %v", path, headers.Values("Allow"))
					}
				}
				if !shared {
					checkProbe(t, probes, "GET", path, 404)
				}
			}
			for _, path := range []string{"/debug", first + "/", first + "/x", "/debug/Info", "/debug/%69nfo", "/debug%2Finfo", "/debug//info", "/debug/./info", "/x/../debug/info"} {
				checkProbe(t, metrics, "GET", path, 404)
			}
			if mode == "shared-compat" {
				probeMethod(t, probes, "POST", "/debug/live", 200, "ok", false)
			} else {
				checkProbe(t, probes, "GET", "/healthz", 200)
			}
			page.ok(personList("1"))
			stream := a.watch("1")
			stream.sendEvent("ADDED", repairTarget("dev"))
			active := a.get("kai")
			managerMetrics(t, metrics, 1, map[string]controllerSamples{"dev-sync": {ready: 1, active: 1}})
			header, body := probeWire(t, metrics, "GET", first, "", "", 200)
			checkMetricsInfo(t, first, header, []byte(body))
			stopManager(a, syscall.SIGTERM, stream, active)
		})
	}
	paths := []string{metricsInfoFlag + "/" + strings.Repeat("x", 254), metricsInfoFlag + "/metrics-info", metricsInfoFlag + "/readyz_2"}
	for len(paths) < 32 {
		paths = append(paths, fmt.Sprintf("%s/debug/v~%d", metricsInfoFlag, len(paths)))
	}
	t.Run("limits", func(t *testing.T) {
		a, _, metrics := observedManager(t, binary, run+" "+strings.Join(paths, " "), false)
		held := a.expect("GET", discovery, nil)
		for _, opt := range paths {
			path := strings.TrimPrefix(opt, metricsInfoFlag)
			headers, body := probeWire(t, metrics, "GET", path, "", "", 200)
			checkMetricsInfo(t, path, headers, []byte(body))
		}
		stopManager(a, syscall.SIGTERM, held)
	})
	for name, extra := range map[string]string{"missing": "", "disabled": " " + metricsFlag + "0"} {
		t.Run("invalid-"+name+"-listener", func(t *testing.T) {
			startRuntime(t, binary, "manager", run+extra+" "+metricsInfoFlag+first, false).finish(true)
		})
	}
	for name, extra := range map[string][]string{
		"missing": {"--metrics-info-path"}, "empty": {metricsInfoFlag}, "duplicate": {metricsInfoFlag + first, metricsInfoFlag + first},
		"relative": {metricsInfoFlag + "debug"}, "root": {metricsInfoFlag + "/"}, "slash": {metricsInfoFlag + first + "/"},
		"dot": {metricsInfoFlag + "/debug/."}, "dot-dot": {metricsInfoFlag + "/debug/../info"}, "empty-segment": {metricsInfoFlag + "/debug//info"},
		"query": {metricsInfoFlag + first + "?arg"}, "fragment": {metricsInfoFlag + first + "#x"}, "space": {metricsInfoFlag + "/a b"},
		"escape": {metricsInfoFlag + "/debug/%69nfo"}, "non-ascii": {metricsInfoFlag + "/π"},
		"metrics":                {metricsInfoFlag + "/metrics"},
		"metrics-child":          {metricsInfoFlag + "/metrics/info"},
		"health":                 {metricsInfoFlag + "/healthz"},
		"ready-child":            {metricsInfoFlag + "/readyz/test"},
		"default-still-reserved": {"--liveness-endpoint-name=/live", metricsInfoFlag + "/healthz"},
		"live-ancestor":          {metricsInfoFlag + "/debug", "--liveness-endpoint-name=/debug/live"},
		"ready-descendant":       {"--readiness-endpoint-name=/debug", metricsInfoFlag + first},
		"overlap":                {metricsInfoFlag + "/debug", metricsInfoFlag + first},
		"reverse":                {metricsInfoFlag + second, metricsInfoFlag + "/debug/nested"},
		"too-long":               {metricsInfoFlag + "/" + strings.Repeat("x", 255)},
		"too-many":               append(paths, metricsInfoFlag+"/more"),
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			q := startScripted(t, binary, func(s *httptest.Server) []string {
				s.Start()
				m := loopback(t)
				defer m.Close()
				args := []string{"manager", strings.TrimPrefix(s.URL, "http://127.0.0.1:"), devController, "--watch", metricsFlag + m.Addr().String()}
				return append(args, extra...)
			})
			q.finish(true)
		})
	}
}
