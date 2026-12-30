package conformance

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

const (
	itemPrefix  = "/webhook/items/"
	itemPattern = itemPrefix + "{name}"
	itemCurrent = itemPrefix + "current"
)

// net/http shields HEAD callers from body bytes. Check the connection
// directly to ensure the representation's length is reported but no
// representation is sent.
func webhookHead(t *testing.T, w webhook, target, representation string) {
	t.Helper()
	c, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", w.address, w.config)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(c, "HEAD %s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n", target, w.address); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(c)
	res, err := http.ReadResponse(reader, &http.Request{Method: "HEAD"})
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 || res.ContentLength != int64(len(representation)) || res.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("HEAD %s: got %d content length %d and type %q, want JSON length %d", target, res.StatusCode, res.ContentLength, res.Header.Get("Content-Type"), len(representation))
	}
	if _, err := reader.ReadByte(); err != io.EOF {
		t.Fatalf("HEAD %s: expected EOF after headers, got %v", target, err)
	}
}

func TestWebhookRoutes(t *testing.T) {
	const media = "application/json"
	t.Run("disabled", func(t *testing.T) {
		w, _, _ := startWebhook(t)
		for _, method := range []string{"GET", "HEAD", "PUT", "PATCH", "DELETE"} {
			w.send(t, method, itemPrefix+"demo", "", nil, "", 405)
		}
		w.send(t, "POST", itemPrefix+"demo", media, []byte("{}"), "", 404)
	})
	w, _, _ := startWebhook(t, "--webhook-tools")
	t.Run("literal-precedence", func(t *testing.T) {
		const current = `{"current":true}`
		if got := w.send(t, "GET", itemCurrent, "", nil, "", 200); string(got) != current {
			t.Fatalf("literal route returned %q", got)
		}
		webhookHead(t, w, itemCurrent, current)
		webhookHead(t, w, "/webhook/started", `{"started":true}`)
		// Literal GET shadows only the same method. DELETE still has a
		// valid parameter binding for the very same request path.
		checkClientJSON(t, w.send(t, "DELETE", itemCurrent, "", nil, "", 200), `{"name":"current","method":"DELETE"}`)
		w.send(t, "OPTIONS", itemCurrent, "", nil, "", 405)
		w.send(t, "HEAD", itemCurrent, media, []byte("{}"), "", 400)
	})
	const name = "aZ._~0-7"
	const target = itemPrefix + name
	for _, method := range []string{"GET", "DELETE"} {
		t.Run(method, func(t *testing.T) {
			want := fmt.Sprintf(`{"name":"%s","method":"%s"}`, name, method)
			raw := w.send(t, method, target+"?name="+privateMessage, "text/plain", nil, "", 200)
			if string(raw) != want {
				t.Fatalf("%s response %q, want %q", method, raw, want)
			}
			if method == "GET" {
				webhookHead(t, w, target+"?ignore=1", want)
			}
			for _, transfer := range []string{"", "chunked"} {
				w.send(t, method, target, media, []byte("{}"), transfer, 400)
			}
		})
	}
	for _, method := range []string{"POST", "PUT", "PATCH"} {
		t.Run(method, func(t *testing.T) {
			for _, tc := range []struct {
				message  any
				valid    bool
				transfer string
			}{{strings.Repeat("界", 80), true, "chunked"}, {strings.Repeat("界", 81), false, ""}, {"  ", false, "100-continue"}, {nil, false, ""}} {
				doc := webhookJSON(t, object{"message": tc.message, "name": privateMessage, "method": "GET"})
				raw := w.send(t, method, target+"?q=1", media+"; charset=utf-8", doc, tc.transfer, 200)
				want := fmt.Sprintf(`{"name":"%s","method":"%s","valid":%t}`, name, method, tc.valid)
				if string(raw) != want {
					t.Fatalf("%s response %q, want %q", method, raw, want)
				}
			}
			for _, doc := range []string{"{", "[]", "null", "{} {}", `{"message":"a","m\u0065ssage":"b"}`} {
				w.send(t, method, target, media, []byte(doc), "", 400)
			}
			w.send(t, method, target, "text/plain", []byte("{}"), "", 415)
			w.send(t, method, target, media, make([]byte, 3<<20+1), "100-continue", 413)
		})
	}
	t.Run("literal-paths", func(t *testing.T) {
		long := strings.Repeat("x", 256-len(itemPrefix))
		for _, value := range []string{"x", "...", long} {
			want := fmt.Sprintf(`{"name":"%s","method":"GET"}`, value)
			checkClientJSON(t, w.send(t, "GET", itemPrefix+value+"?q=more", "", nil, "", 200), want)
		}
		for _, suffix := range []string{"", ".", "..", "/a", "a/b", "a/", "a//", "a%2Fb", "a%41", "a+b", "%2E", "a:b", "%7Bname%7D", long + "x"} {
			w.send(t, "GET", itemPrefix+suffix, "", nil, "", 404)
		}
		for _, method := range []string{"OPTIONS", "REPORT", "get"} {
			w.send(t, method, target, "", nil, "", 405)
		}
		w.send(t, "GET", "/Webhook/items/demo", "", nil, "", 404)
		w.send(t, "GET", "/webhook/%69tems/demo", "", nil, "", 404)
	})
}
