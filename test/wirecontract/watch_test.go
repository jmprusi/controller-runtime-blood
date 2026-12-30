//go:build protobuf

package wirecontract

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"os/exec"
	"reflect"
	"testing"
	"testing/iotest"
	"time"

	v1 "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer/protobuf"
	"k8s.io/apimachinery/pkg/runtime/serializer/streaming"
	"k8s.io/apimachinery/pkg/watch"
	clientwatch "k8s.io/client-go/rest/watch"
)

type wireEvent struct {
	Action watch.EventType `json:"type"`
	Object json.RawMessage `json:"object"`
}

// One raw WatchEvent per four-byte big-endian frame. Only the embedded
// RawExtension carries a Kubernetes runtime.Unknown envelope.
func TestWatchWire(t *testing.T) {
	scheme := runtime.NewScheme()
	for gvk, typ := range rootTypes() {
		scheme.AddKnownTypeWithName(gvk, reflect.New(typ).Interface().(runtime.Object))
	}
	plain := protobuf.NewRawSerializer(scheme, scheme)
	embedded := protobuf.NewSerializer(scheme, scheme)
	var stream bytes.Buffer
	encoder := clientwatch.NewEncoder(streaming.NewEncoder(protobuf.LengthDelimitedFramer.NewFrameWriter(&stream), plain), embedded)
	gvk := meta.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}
	row := func(rv string) *v1.ConfigMap {
		return &v1.ConfigMap{TypeMeta: gvk, ObjectMeta: meta.ObjectMeta{Name: "item", Namespace: "dev", UID: "one", ResourceVersion: rv}, Data: map[string]string{"value": rv}, BinaryData: map[string][]byte{"key": {0, 255, 1}}}
	}
	events := []watch.Event{
		{Type: watch.Added, Object: row("1")},
		{Type: watch.Modified, Object: row("2")},
		{Type: watch.Bookmark, Object: &v1.ConfigMap{TypeMeta: gvk, ObjectMeta: meta.ObjectMeta{ResourceVersion: "3", Annotations: map[string]string{"k8s.io/initial-events-end": "true"}}}},
		{Type: watch.Deleted, Object: row("4")},
		{Type: watch.Error, Object: &meta.Status{TypeMeta: meta.TypeMeta{APIVersion: "v1", Kind: "Status"}, Status: "Failure", Reason: meta.StatusReasonExpired, Code: 410, Message: "expired"}},
	}
	var samples []wireInput
	for i := range events {
		before := stream.Len()
		if err := encoder.Encode(&events[i]); err != nil {
			t.Fatal(err)
		}
		raw := stream.Bytes()[before:]
		if len(raw) < 5 || binary.BigEndian.Uint32(raw[:4]) != uint32(len(raw)-4) {
			t.Fatal("wrong watch frame length")
		}
		samples = append(samples, wireInput{Version: "v1", Kind: "ConfigMap", Data: bytes.Clone(raw)})
	}
	compare := func(t *testing.T, i int, action watch.EventType, raw []byte) {
		t.Helper()
		if action != events[i].Type {
			t.Fatalf("event %d: unexpected action %s", i, action)
		}
		want, err := json.Marshal(events[i].Object)
		if err != nil {
			t.Fatal(err)
		}
		wireCase{gvk: events[i].Object.GetObjectKind().GroupVersionKind(), variant: string(action), want: want}.check(t, raw)
	}
	t.Run("upstream", func(t *testing.T) {
		source := io.NopCloser(iotest.OneByteReader(bytes.NewReader(stream.Bytes())))
		dec := clientwatch.NewDecoder(streaming.NewDecoder(protobuf.LengthDelimitedFramer.NewFrameReader(source), plain), embedded)
		defer dec.Close()
		for i := range events {
			action, obj, err := dec.Decode()
			if err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(obj)
			if err != nil {
				t.Fatal(err)
			}
			compare(t, i, action, raw)
		}
		if _, _, err := dec.Decode(); err != io.EOF {
			t.Fatalf("expected boundary EOF, got %v", err)
		}
	})
	t.Run("bloodclient", func(t *testing.T) {
		input, err := json.Marshal(samples)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--decode-protobuf-watch")
		cmd.Stdin = bytes.NewReader(input)
		output, err := cmd.Output()
		if err != nil {
			t.Fatal(err)
		}
		var rows []wireEvent
		if err := json.Unmarshal(output, &rows); err != nil || len(rows) != len(events) {
			t.Fatalf("watch output length %d: %v", len(rows), err)
		}
		for i, row := range rows {
			compare(t, i, row.Action, row.Object)
		}
	})
}
