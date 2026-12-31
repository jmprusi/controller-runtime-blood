//go:build offline

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
)

type providedLogTrace struct {
	All    []byte `json:"all"`
	First  []byte `json:"first"`
	EOF    bool   `json:"eof"`
	Failed bool   `json:"failed"`
	Closed bool   `json:"closed"`
	Denied bool   `json:"denied"`
}

type localLogTransport func(*http.Request) (*http.Response, error)

func (f localLogTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

type suppliedBody struct {
	io.Reader
	closed bool
}

func (b *suppliedBody) Close() error { b.closed = true; return nil }

// client-go supplies Pod logs as an io.ReadCloser returned by its transport.
// Keep the body entirely in memory. An invalid UTF-8 byte and a split rune
// check that neither reading mode needs line parsing or UTF-8 conversion.
func upstreamProvidedLogs(t *testing.T) providedLogTrace {
	t.Helper()
	var trace providedLogTrace
	var live *suppliedBody
	requests := 0
	transport := localLogTransport(func(req *http.Request) (*http.Response, error) {
		requests++
		if req.Method != "GET" || req.URL.Path != "/api/v1/namespaces/dev/pods/demo/log" || req.Header.Get("Authorization") != "" {
			return nil, fmt.Errorf("unexpected log request")
		}
		code, media := 200, "text/plain"
		var body io.ReadCloser
		switch req.URL.Query().Encode() {
		case "container=main&limitBytes=100&previous=true&sinceSeconds=60&tailLines=0&timestamps=true":
			body = io.NopCloser(io.MultiReader(bytes.NewReader([]byte{0, 255, 'a', 0xc3}), bytes.NewReader([]byte{0xa9, '\n', 'z'})))
		case "container=main&follow=true":
			live = &suppliedBody{Reader: io.MultiReader(bytes.NewReader([]byte{'a', 0, 255}), providedFailure{})}
			body = live
		case "container=denied":
			code, media = 403, "application/json"
			body = io.NopCloser(strings.NewReader(`{"apiVersion":"v1","kind":"Status","status":"Failure","code":403,"reason":"Forbidden"}`))
		default:
			return nil, fmt.Errorf("unexpected pod log options: %v", req.URL.Query())
		}
		return &http.Response{Request: req, StatusCode: code, Header: http.Header{"Content-Type": {media}}, Body: body}, nil
	})
	api, err := coreclient.NewForConfigAndClient(&rest.Config{Host: "https://fixture.invalid", QPS: -1}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	pods := api.Pods("dev")
	get := func(opts core.PodLogOptions) io.ReadCloser {
		t.Helper()
		stream, err := pods.GetLogs("demo", &opts).Stream(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = stream.Close() })
		return stream
	}
	finite := get(core.PodLogOptions{Container: "main", Previous: true, SinceSeconds: new(int64(60)), TailLines: new(int64(0)), Timestamps: true, LimitBytes: new(int64(100))})
	trace.All, err = io.ReadAll(finite)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 32)
	n, err := finite.Read(buf)
	trace.EOF = n == 0 && errors.Is(err, io.EOF)
	follow := get(core.PodLogOptions{Container: "main", Follow: true})
	n, err = follow.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	trace.First = bytes.Clone(buf[:n])
	_, err = follow.Read(buf)
	trace.Failed = errors.Is(err, io.ErrUnexpectedEOF)
	if err = follow.Close(); err != nil {
		t.Fatal(err)
	}
	trace.Closed = live.closed
	_, err = pods.GetLogs("demo", &core.PodLogOptions{Container: "denied"}).Stream(t.Context())
	trace.Denied = apierrors.IsForbidden(err)
	if requests != 3 {
		t.Fatalf("expected 3 requests including rejection, got %d", requests)
	}
	return trace
}

type providedFailure struct{}

func (providedFailure) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestProvidedLogs(t *testing.T) {
	want := providedLogTrace{All: []byte{0, 255, 'a', 0xc3, 0xa9, '\n', 'z'}, First: []byte{'a', 0, 255}, EOF: true, Failed: true, Closed: true, Denied: true}
	for _, host := range []string{"upstream", "bloodclient"} {
		t.Run(host, func(t *testing.T) {
			var got providedLogTrace
			if host == "upstream" {
				got = upstreamProvidedLogs(t)
			} else {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--provided-logs")
				cmd.Env = []string{"PATH=", "HOME=" + t.TempDir(), "KUBECONFIG="}
				data, err := cmd.Output()
				if err != nil {
					t.Fatal(err)
				}
				if err = json.Unmarshal(data, &got); err != nil {
					t.Fatal(err)
				}
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
}
