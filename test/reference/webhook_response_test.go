package main

import (
	"bytes"
	"fmt"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

type replyBuffer struct {
	net.Conn
	output bytes.Buffer
}

func (w *replyBuffer) Write(p []byte) (int, error)    { return w.output.Write(p) }
func (*replyBuffer) SetWriteDeadline(time.Time) error { return nil }

func TestWebhookResponseFraming(t *testing.T) {
	for _, method := range []string{"GET", "HEAD", "POST", "PUT", "PATCH"} {
		var wire replyBuffer
		code, headers, body := greetingResponse("empty").prepare("application/json")
		writeWebhook(&wire, &http.Request{Method: method}, code, headers, body)
		head, payload, ok := strings.Cut(wire.output.String(), "\r\n\r\n")
		if !ok || payload != "" || strings.Contains(head, "Content-") || !strings.Contains(head, "X-Result: empty") {
			t.Fatalf("invalid 204 for %s: %q", method, wire.output.String())
		}
	}
	var wire replyBuffer
	code, headers, body := greetingResponse("text").prepare("application/json")
	writeWebhook(&wire, &http.Request{Method: "HEAD"}, code, headers, body)
	head, payload, ok := strings.Cut(wire.output.String(), "\r\n\r\n")
	if !ok || payload != "" || !strings.Contains(head, fmt.Sprintf("Content-Length: %d", len(body))) {
		t.Fatal("HEAD must report the size of the UTF-8 GET response without sending it")
	}
}

func TestWebhookResponseValidation(t *testing.T) {
	check := func(r WebhookResponse, valid bool) {
		t.Helper()
		code, headers, body := r.prepare("application/json")
		if valid {
			if code != r.Code || !bytes.Equal(body, r.Body) || len(headers) != len(r.Headers)+1 {
				t.Fatalf("unexpected valid result: %d, %d fields", code, len(headers))
			}
			for _, h := range r.Headers {
				if headers.Get(h.Key) != h.Value {
					t.Fatalf("lost response field %q", h.Key)
				}
			}
		} else if code != 500 || len(headers) != 1 || headers.Get("Content-Type") != webhookPlain || len(body) != 0 {
			t.Fatal("invalid reply leaked response fields or content")
		}
	}
	for _, h := range []WebhookField{
		{"X-App-Test", "a\r\nX-App-Evil: injected"}, {"X-App-Test", "a\n"}, {"X-App-Bad\r", "x"},
		{"X-App-Nonascii", "✓"}, {"X-App-Trimming", " bad"}, {"X-App-Trimming", "bad "},
		{"X-App-", "missing"}, {"X-App--A", "two"}, {"X-App-A", ""}, {"X-App-A", "x\x00y"},
		{"X-App-" + strings.Repeat("x", 59), "ok"}, {"X-App-Size", strings.Repeat("a", 513)},
		{"Content-Length", "0"}, {"content-type", "text/html"}, {"Transfer-Encoding", "chunked"},
		{"Connection", "keep-alive"}, {"Set-Cookie", "a=1"}, {"Access-Control-Allow-Origin", "*"},
		{"X-Accel-Redirect", "/internal"}, {"X-Frame-Options", "DENY"}, {"X-Content-Type-Options", "nosniff"},
		{"Retry-After", "-1"}, {"Retry-After", "+1"}, {"Retry-After", "01"}, {"Retry-After", "86401"},
		{"ETag", "unquoted"}, {"ETag", `"bad tag"`}, {"ETag", `"split"""`}, {"x-WORKER", "other"},
	} {
		check(WebhookResponse{Code: 202, Body: []byte("private"), Headers: []WebhookField{{"X-Worker", "private"}, h}}, false)
	}
	for _, code := range []int{0, 100, 101, 204, 301, 600} {
		check(WebhookResponse{Code: code, Body: []byte("private")}, false)
	}
	check(WebhookResponse{Code: 200, Media: 99}, false)
	check(WebhookResponse{Code: 200, Media: WebhookText, Body: []byte{0xff}}, false)
	check(WebhookResponse{Code: 200, Media: WebhookText, Body: bytes.Repeat([]byte("x"), webhookBodyLimit)}, true)
	check(WebhookResponse{Code: 200, Media: WebhookText, Body: bytes.Repeat([]byte("x"), webhookBodyLimit+1)}, false)
	check(WebhookResponse{Code: 201, Headers: []WebhookField{
		{"X-App-" + strings.Repeat("A", 58), strings.Repeat("a", 512)}, {"Retry-After", "86400"},
		{"ETag", `W/"weak"`}, {"X-Request-ID", "request"}, {"X-Correlation-ID", "correlation"},
	}}, true)
	check(WebhookResponse{Code: 429, Headers: []WebhookField{{"Retry-After", "0"}}}, true)
	r := WebhookResponse{Code: http.StatusOK}
	for i := range 17 {
		name := fmt.Sprintf("X-App-%02d", i)
		r.Headers = append(r.Headers, WebhookField{name, strings.Repeat("x", 256-4-len(name))})
	}
	check(r, false)
	r.Headers = r.Headers[:16]
	check(r, true)
	r.Headers[0].Value += "x"
	check(r, false)
}
