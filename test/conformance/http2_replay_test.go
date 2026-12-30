package conformance

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// A connection can end after the API server has received a full mutation.
// Refuse that stream explicitly and count requests across all connections.
// A caller can decide to retry, but the transport must not replay the write.
func TestHTTP2MutationReplay(t *testing.T) {
	binary := clientBinary(t)
	cert, ca := clientChain(t, "127.0.0.1")
	for _, signal := range []string{"refused", "goaway"} {
		for _, method := range []string{"PATCH", "DELETE"} {
			t.Run(signal+"-"+method, func(t *testing.T) {
				var reads, writes, completed atomic.Int32
				intent := ""
				if method == "PATCH" {
					intent = `{"spec":{"message":"changed"}}`
				}
				s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Errorf("unexpected fallback %s", r.Proto) }))
				// net/http's normal handler cannot choose the RST_STREAM code or
				// GOAWAY watermark. Keep its verified TLS listener and drive h2 here.
				s.Config.TLSNextProto = map[string]func(*http.Server, *tls.Conn, http.Handler){
					"h2": func(_ *http.Server, c *tls.Conn, _ http.Handler) {
						defer c.Close()
						c.SetDeadline(time.Now().Add(5 * time.Second))
						preface := make([]byte, len(http2.ClientPreface))
						if _, err := io.ReadFull(c, preface); err != nil || string(preface) != http2.ClientPreface {
							t.Errorf("client preface: %v", err)
							return
						}
						f := http2.NewFramer(c, c)
						f.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
						if err := f.WriteSettings(); err != nil {
							t.Error(err)
							return
						}
						var last uint32
						var body bytes.Buffer
						for {
							frame, err := f.ReadFrame()
							if err != nil {
								return
							}
							id := frame.Header().StreamID
							switch v := frame.(type) {
							case *http2.SettingsFrame:
								if !v.IsAck() {
									f.WriteSettingsAck()
								}
								continue
							case *http2.MetaHeadersFrame:
								path, verb := v.PseudoValue("path"), v.PseudoValue("method")
								if verb == "GET" && path == "/apis/lab.example/v1" {
									reads.Add(1)
									last = id
									var b bytes.Buffer
									enc := hpack.NewEncoder(&b)
									enc.WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
									enc.WriteField(hpack.HeaderField{Name: "content-type", Value: "application/json"})
									f.WriteHeaders(http2.HeadersFrameParam{StreamID: id, EndHeaders: true, BlockFragment: b.Bytes()})
									f.WriteData(id, true, []byte(groupDiscovery))
									continue
								}
								if verb != method || path != people+"/kai" {
									t.Errorf("unexpected request %s %s", verb, path)
									return
								}
								if writes.Add(1) != 1 {
									// End the test promptly if the client did retry.
									f.WriteRSTStream(id, http2.ErrCodeCancel)
									return
								}
								length := ""
								for _, h := range v.RegularFields() {
									if h.Name == "content-length" {
										length = h.Value
									}
								}
								if method == "PATCH" && length != strconv.Itoa(len(intent)) || method == "DELETE" && length != "" && length != "0" {
									t.Errorf("unexpected %s content-length %q", verb, length)
								}
								if !v.StreamEnded() {
									continue
								}
							case *http2.DataFrame:
								body.Write(v.Data())
								if !v.StreamEnded() {
									continue
								}
							default:
								continue
							}
							completed.Add(1)
							if body.String() != intent {
								t.Errorf("%s body %q, want %q", method, body.String(), intent)
							}
							if signal == "goaway" {
								if err := f.WriteGoAway(last, http2.ErrCodeNo, nil); err != nil {
									t.Error(err)
								}
								return
							}
							if err := f.WriteRSTStream(id, http2.ErrCodeRefusedStream); err != nil {
								t.Error(err)
								return
							}
						}
					},
				}
				startProtocolServer(t, s, cert, "direct")
				defer s.Close()
				ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, binary, "client", s.URL, strings.ToLower(method), personVersion, "Person", "--namespace=dev", "--name=kai", ca, "--http2")
				cmd.Stdin = strings.NewReader(intent)
				out, err := cmd.Output()
				if err == nil || ctx.Err() != nil || cmd.ProcessState == nil || !cmd.ProcessState.Exited() || len(out) != 0 || reads.Load() != 1 || writes.Load() != 1 || completed.Load() != 1 {
					t.Fatalf("want failure after a single %s, got %v, %d output bytes, %d discoveries, %d writes (%d complete)", method, err, len(out), reads.Load(), writes.Load(), completed.Load())
				}
			})
		}
	}
}
