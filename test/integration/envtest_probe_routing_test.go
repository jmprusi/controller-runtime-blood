//go:build envtest

package integration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

func TestKubernetesProbeRouting(t *testing.T) {
	cfg, _ := startControlPlane(t)
	const live = "/operator/status/live"
	const ready = "/operator/status/ready"
	type sample struct {
		code                       int
		body, contentType, nosniff string
	}
	expected := map[string]sample{}
	for _, binary := range []string{"upstream", "reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "probes-"+binary)
			addr, reader := metricsListener(t)
			defer reader.CloseIdleConnections()
			var upstream func(context.Context) error
			if binary == "upstream" {
				m, err := manager.New(c.cfg, manager.Options{Metrics: metrics.Options{BindAddress: "0"}, HealthProbeBindAddress: addr,
					LivenessEndpointName: live, ReadinessEndpointName: ready})
				checkAPI(t, err)
				checkAPI(t, m.AddHealthzCheck("alive", healthz.Ping))
				checkAPI(t, m.AddReadyzCheck("ok", healthz.Ping))
				checkAPI(t, m.AddReadyzCheck("changed", func(*http.Request) error { return errors.New("check failed") }))
				upstream = m.Start
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				return c.configured(ctx, binary, "manager", "kubeconfig", "--watch", "--cache",
					"--controller=writer,lab.example/v1,Greeting,"+c.ns+",greeting",
					"--health-probe-bind-address="+addr, "--liveness-endpoint-name="+live, "--readiness-endpoint-name="+ready,
					"--probe-compat", "--health-check=alive,ping", "--ready-check=ok,ping", "--ready-check=changed,reconciled,writer")
			}, upstream)
			defer run.stop(t)
			request := func(method, path string) (sample, error) {
				var data io.Reader
				if method == "POST" || method == "PUT" || method == "PATCH" || method == "CHECK" {
					data = strings.NewReader("probe input")
				}
				req, err := http.NewRequestWithContext(ctx, method, "http://"+addr+path, data)
				checkAPI(t, err)
				reply, err := reader.Do(req)
				if err != nil {
					return sample{}, err
				}
				defer reply.Body.Close()
				body, err := io.ReadAll(reply.Body)
				return sample{reply.StatusCode, string(body), reply.Header.Get("Content-Type"), reply.Header.Get("X-Content-Type-Options")}, err
			}
			awaitOperator(t, run, "cache ready on alternate route", func() (bool, string) {
				got, err := request("GET", ready+"?exclude=changed")
				return err == nil && got.code == 200, fmt.Sprintf("%+v %v", got, err)
			})
			for _, tc := range []struct {
				path string
				code int
			}{
				{live, 200}, {live + "/", 200}, {live + "?verbose", 200}, {live + "/alive", 200},
				{ready, 500}, {ready + "/changed", 500}, {ready + "/ok", 200},
				{ready + "?verbose&exclude=changed&exclude=missing", 200}, {ready + "/changed?exclude=changed", 500},
				{live + "/absent", 404}, {live + "-wrong", 404}, {"/healthz", 404}, {"/readyz", 404},
			} {
				for _, method := range []string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "CHECK"} {
					id := method + " " + tc.path
					reply, err := request(method, tc.path)
					checkAPI(t, err)
					if reply.code != tc.code || method == "HEAD" && reply.body != "" || tc.path == ready && strings.Contains(reply.body, "internal server error: check failed") || strings.Contains(reply.body, "probe input") {
						t.Fatalf("%s: unexpected response %+v", id, reply)
					}
					if binary == "upstream" {
						expected[id] = reply
					} else if want, ok := expected[id]; !ok || reply != want {
						t.Fatalf("%s: got %+v, upstream %+v", id, reply, want)
					}
				}
			}
		})
	}
}
