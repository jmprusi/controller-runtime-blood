package conformance

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

func (r request) gzipJSON(t *testing.T, body object) {
	t.Helper()
	r.ResponseWriter.Header().Set("Content-Encoding", "gzip")
	z := gzip.NewWriter(r.ResponseWriter)
	if err := json.NewEncoder(z).Encode(body); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	close(r.done)
}

// Exercise response decoding independently from the controller policy.
// A rejected object must never be used to derive a write.
func testParity(t *testing.T, binary string) {
	cm := configMap("a", "4", "x", nil)
	initial := list(cm)
	get := read("a", cm)
	change := patch("a", "4", "x")
	wrong := configMap("a", "4", "x", nil)
	wrong["apiVersion"] = "example.com/v1"
	wrongList := list(cm)
	wrongList.response["apiVersion"] = "example.com/v1"
	wrongPatch := patch("a", "4", "x")
	wrongPatch.response = wrong
	// A Kubernetes Status can carry an error even in an HTTP 200 response.
	embedded := func(e exchange, code int) exchange {
		e.response = e.reject(code).response
		return e
	}
	fresh := read("a", configMap("a", "5", "new", nil))
	retry := patch("a", "5", "new")
	immutable := configMap("a", "4", "x", nil)
	immutable["immutable"] = 123
	emptyKind := configMap("a", "4", "x", nil)
	emptyKind["kind"] = ""
	emptyVersion := configMap("a", "4", "x", nil)
	emptyVersion["apiVersion"] = ""
	badDate := configMap("a", "4", "x", nil)
	badDate["metadata"].(object)["deletionTimestamp"] = "bogus"
	badBinary := configMap("a", "4", "x", nil)
	badBinary["binaryData"] = object{"blob": "bad"}
	wrapped := configMap("a", "4", "x", nil)
	wrapped["binaryData"] = object{"blob": "aG\r\nVsbG8="}
	nullString := configMap("a", "4", nil, nil)
	nullString["data"] = object{"message": nil}
	missingVersion := configMap("a", "4", "x", nil)
	delete(missingVersion, "apiVersion")
	numeric := configMap("a", "4", 42, nil)
	watching := []string{"--watch"}
	unknown := watch("3").reject(410)
	unknown.response["reason"] = "Unknown"
	contradictory := watch("3").reject(410)
	contradictory.response["reason"] = "InternalError"
	t.Run("empty-path-chunked-get", func(t *testing.T) {
		t.Setenv("PATH", t.TempDir())
		q := startQueue(t, binary)
		q.respond(initial)
		r := q.next(get)
		r.ResponseWriter.Header().Set("Content-Type", "application/json; charset=utf-8")
		r.ResponseWriter.Header().Set("Trailer", "X-Request-ID")
		r.ResponseWriter.(http.Flusher).Flush() // Force chunked encoding.
		const message = "é\r\n\"hello\" \\ 🩸"
		large := configMap("a", "5", message, "old")
		large["data"].(object)["ignore"] = strings.Repeat("界", 65536)
		if err := json.NewEncoder(r.ResponseWriter).Encode(large); err != nil {
			t.Fatal(err)
		}
		r.ResponseWriter.Header().Set("X-Request-ID", "complete")
		close(r.done)
		q.respond(patch("a", "5", message))
		q.finish(false)
	})
	t.Run("empty-path-fragmented-watch", func(t *testing.T) {
		t.Setenv("PATH", t.TempDir())
		q := startQueue(t, binary, "--watch", "--cache")
		const start, end = "start+/=&%?#", "end+/=&%?#"
		q.respond(snapshot(start))
		stream := q.next(watch(start))
		const message = "watch 🩸\n\"quoted\""
		frame, err := json.Marshal(event("ADDED", configMap("a", end, message, nil)))
		if err != nil {
			t.Fatal(err)
		}
		// Split a UTF-8 character across HTTP chunks. Keep the stream open
		// until the entire value has been decoded and written back.
		split := bytes.Index(frame, []byte("🩸")) + 2
		for _, data := range [][]byte{frame[:split], append(frame[split:], '\n')} {
			if _, err := stream.ResponseWriter.Write(data); err != nil {
				t.Fatal(err)
			}
			stream.ResponseWriter.(http.Flusher).Flush()
		}
		q.respond(patch("a", end, message))
		close(stream.done)
		q.respond(watch(end).reject(403))
		q.finish(true)
	})
	for _, tc := range []struct {
		name  string
		flags []string
		fail  bool
		steps []exchange
	}{
		{"foreign-list-version", nil, true, []exchange{wrongList}},
		{"foreign-get-version", nil, true, []exchange{initial, read("a", wrong)}},
		{"foreign-patch-version", nil, true, []exchange{initial, get, wrongPatch}},
		{"status-in-list", nil, true, []exchange{embedded(list(), 403)}},
		{"status-in-patch", nil, true, []exchange{initial, get, embedded(change, 403)}},
		{"not-found-in-get", nil, false, []exchange{initial, embedded(get, 404)}},
		{"not-found-in-patch", nil, false, []exchange{initial, get, embedded(change, 404)}},
		{"conflict-in-get", nil, false, []exchange{initial, embedded(get, 409), fresh, retry}},
		{"conflict-in-patch", nil, false, []exchange{initial, get, embedded(change, 409), fresh, retry}},
		{"invalid-immutable", nil, true, []exchange{initial, read("a", immutable)}},
		{"empty-kind", nil, false, []exchange{initial, read("a", emptyKind), change}},
		{"empty-api-version", nil, false, []exchange{initial, read("a", emptyVersion), change}},
		{"invalid-timestamp", nil, true, []exchange{initial, read("a", badDate)}},
		{"invalid-binary-data", nil, true, []exchange{initial, read("a", badBinary)}},
		{"wrapped-binary-data", nil, false, []exchange{initial, read("a", wrapped), change}},
		{"null-map-value", nil, false, []exchange{initial, read("a", nullString), patch("a", "4", "")}},
		{"foreign-watch-version", watching, true, []exchange{snapshot("3"), batch("3", event("ADDED", wrong))}},
		{"missing-watch-version", watching, true, []exchange{snapshot("3"), batch("3", event("ADDED", missingVersion))}},
		{"invalid-watch-data", watching, true, []exchange{snapshot("3"), batch("3", event("ADDED", numeric))}},
		// 410 supplies a fallback for unknown reasons. A known non-expiry
		// reason is authoritative, both on HTTP and in a streamed Status.
		{"watch-410-unknown", watching, true, []exchange{
			snapshot("3"), batch("3", event("ERROR", unknown.response)), snapshot("5"), watch("5").reject(403),
		}},
		{"watch-410-known", watching, true, []exchange{snapshot("3"), batch("3", event("ERROR", contradictory.response))}},
		{"http-410-known", watching, true, []exchange{snapshot("3"), contradictory}},
	} {
		t.Run(tc.name, func(t *testing.T) { runArgs(t, binary, tc.flags, tc.fail, tc.steps...) })
	}
	t.Run("gzip-list", func(t *testing.T) {
		q := startQueue(t, binary)
		q.next(initial).gzipJSON(t, initial.response)
		q.respond(get)
		q.respond(change)
		q.finish(false)
	})
	t.Run("gzip-get", func(t *testing.T) {
		q := startQueue(t, binary)
		q.respond(initial)
		q.next(get).gzipJSON(t, cm)
		q.respond(change)
		q.finish(false)
	})
	for _, mode := range []string{"gzip-watch", "early-hints-watch"} {
		t.Run(mode, func(t *testing.T) {
			q := startQueue(t, binary, "--watch")
			q.respond(snapshot("3"))
			stream := q.next(watch("3"))
			if mode == "gzip-watch" {
				stream.gzipJSON(t, event("ADDED", cm))
			} else {
				stream.WriteHeader(103)
				stream.sendEvent("ADDED", cm)
				close(stream.done)
			}
			q.respond(get)
			q.respond(change)
			q.respond(watch("4").reject(403))
			q.finish(true)
		})
	}
	t.Run("content-type", func(t *testing.T) {
		q := startQueue(t, binary)
		q.respond(initial)
		r := q.next(get)
		r.ResponseWriter.Header().Set("Content-Type", "text/plain")
		r.reply(get)
		q.finish(true)
	})
	t.Run("redirect", func(t *testing.T) {
		q := startQueue(t, binary)
		q.respond(initial)
		q.respond(get)
		r := q.next(change)
		r.ResponseWriter.Header().Set("Location", "/unexpected")
		r.WriteHeader(307)
		close(r.done)
		q.finish(true)
	})
	// Watch frames are JSON objects, independent of line and packet boundaries.
	t.Run("watch-framing", func(t *testing.T) {
		q := startQueue(t, binary, "--watch")
		q.respond(snapshot("3"))
		stream := q.next(watch("3"))
		embedded := configMap("a", "4", "} { \" 🩸", nil)
		pretty, err := json.MarshalIndent(event("ADDED", embedded), "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		io.WriteString(stream.ResponseWriter, " \t\r\n")
		stream.ResponseWriter.Write(pretty)
		stream.sendEvent("BOOKMARK", object{"apiVersion": "v1", "kind": "ConfigMap", "metadata": object{"resourceVersion": "5"}})
		q.respond(get)
		q.respond(change)
		close(stream.done)
		q.respond(watch("5").reject(403))
		q.finish(true)
	})
	t.Run("watch-truncated", func(t *testing.T) {
		q := startQueue(t, binary, "--watch")
		q.respond(snapshot("3"))
		stream := q.next(watch("3"))
		stream.sendEvent("BOOKMARK", object{"apiVersion": "v1", "kind": "ConfigMap", "metadata": object{"resourceVersion": "5"}})
		io.WriteString(stream.ResponseWriter, `{"type":"ADDED","object":{"metadata":`)
		close(stream.done)
		q.respond(watch("5").reject(403))
		q.finish(true)
	})
}
