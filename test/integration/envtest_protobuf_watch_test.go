//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
)

type partialWatchEvent struct {
	Type   watch.EventType `json:"type"`
	Object json.RawMessage `json:"object"`
}

func upstreamPartialEvents(t *testing.T, ctx context.Context, cfg *rest.Config, ns, rv string) []partialWatchEvent {
	t.Helper()
	api, err := metadata.NewForConfig(cfg)
	checkAPI(t, err)
	configs := api.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace(ns)
	stream, err := configs.Watch(ctx, metav1.ListOptions{ResourceVersion: rv, LabelSelector: "watched=yes"})
	checkAPI(t, err)
	defer stream.Stop()
	var events []partialWatchEvent
	for len(events) < 3 {
		select {
		case <-ctx.Done():
			t.Fatal("timed out waiting for partial protobuf events")
		case e, open := <-stream.ResultChan():
			if !open || e.Type == watch.Error {
				t.Fatal("interrupted metadata watch")
			}
			if e.Type == watch.Bookmark {
				continue
			}
			item, ok := e.Object.(*metav1.PartialObjectMetadata)
			if !ok {
				t.Fatalf("unexpected metadata watch object %T", e.Object)
			}
			// client-go clears TypeMeta after decoding the typed object.
			row := item.DeepCopy()
			if row.TypeMeta == (metav1.TypeMeta{}) {
				row.TypeMeta = metav1.TypeMeta{APIVersion: "meta.k8s.io/v1", Kind: "PartialObjectMetadata"}
			}
			raw, err := json.Marshal(row)
			checkAPI(t, err)
			events = append(events, partialWatchEvent{e.Type, raw})
		}
	}
	return events
}

func TestKubernetesProtobufWatch(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, host := range []string{"upstream", "bloodclient"} {
		t.Run(host, func(t *testing.T) {
			for _, mode := range []string{"mask", "metadata"} {
				t.Run(mode, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
					defer cancel()
					ns := "protowatch-" + host + "-" + mode
					c := provisionScopedOperator(t, cfg, ns, []rbac.PolicyRule{{
						APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"watch"},
					}})
					front, observations := protobufEndpointH2(t, c, true)
					front.ContentType, front.AcceptContentTypes = runtime.ContentTypeProtobuf, protobufAccept

					// The admin's snapshot is a replay barrier. A watch-only
					// account must consume the history, never LIST on its own.
					configs := c.admin.CoreV1().ConfigMaps(ns)
					before, err := configs.List(ctx, metav1.ListOptions{})
					checkAPI(t, err)
					rv := before.ResourceVersion
					if rv == "" {
						t.Fatal("missing initial snapshot revision")
					}
					create := func(name, label string) *core.ConfigMap {
						t.Helper()
						row, err := configs.Create(ctx, &core.ConfigMap{
							ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"watched": label}, Annotations: map[string]string{"stage": "one"}},
							Data:       map[string]string{"secret": "not-public", "stage": "one"},
						}, metav1.CreateOptions{})
						checkAPI(t, err)
						return row
					}
					create("unselected", "no")
					if mode == "mask" {
						create("skip", "yes")
					}
					original := create("visible", "yes")
					modified := original.DeepCopy()
					modified.Data["stage"] = "two"
					modified.Annotations["stage"] = "two"
					modified, err = configs.Update(ctx, modified, metav1.UpdateOptions{})
					checkAPI(t, err)
					checkAPI(t, configs.Delete(ctx, original.Name, metav1.DeleteOptions{}))

					var masked []maskedEvent
					var partial []partialWatchEvent
					if host == "upstream" {
						if mode == "mask" {
							masked = upstreamInterceptedEvents(t, ctx, front, ns, rv)
						} else {
							partial = upstreamPartialEvents(t, ctx, front, ns, rv)
						}
					} else {
						cmd := c.configured(ctx, host, "--protobuf-watch-"+mode)
						cmd.Stdin = strings.NewReader(fmt.Sprintf(`{"ns":%q,"rv":%q}`, ns, rv))
						var diag bytes.Buffer
						cmd.Stderr = &diag
						out, err := cmd.Output()
						checkAPI(t, err)
						if bytes.Contains(out, []byte("not-public")) || bytes.Contains(diag.Bytes(), []byte("not-public")) {
							t.Fatal("watch leaked unprojected ConfigMap data")
						}
						if mode == "mask" {
							checkAPI(t, json.Unmarshal(out, &masked))
						} else {
							checkAPI(t, json.Unmarshal(out, &partial))
						}
					}

					accept := protobufAccept
					if mode == "metadata" {
						const as = ";as=PartialObjectMetadata;g=meta.k8s.io;v=v1"
						accept = runtime.ContentTypeProtobuf + as + "," + runtime.ContentTypeJSON + as + "," + runtime.ContentTypeJSON
					}
					seen := 0
					for _, wire := range observations() {
						t.Logf("%+v", wire)
						if !strings.Contains(wire.path, "/namespaces/") {
							if wire.watch || wire.code != 200 || wire.media != runtime.ContentTypeJSON {
								t.Errorf("unexpected discovery: %+v", wire)
							}
							continue
						}
						seen++
						if wire.path != "/api/v1/namespaces/"+ns+"/configmaps" || wire.code != 200 || !wire.watch ||
							wire.selector != "watched=yes" || wire.rv != rv || wire.accept != accept ||
							wire.media != runtime.ContentTypeProtobuf || wire.stream != "watch" {
							t.Errorf("unexpected protobuf watch: %+v", wire)
						}
					}
					if seen != 1 {
						t.Fatalf("expected one scoped watch, got %d namespaced calls", seen)
					}
					if mode == "metadata" {
						for _, event := range partial {
							var fields map[string]json.RawMessage
							checkAPI(t, json.Unmarshal(event.Object, &fields))
							var row metav1.PartialObjectMetadata
							checkAPI(t, json.Unmarshal(event.Object, &row))
							if len(fields) != 3 || row.APIVersion != "meta.k8s.io/v1" || row.Kind != "PartialObjectMetadata" ||
								row.Namespace != ns || row.Labels["watched"] != "yes" {
								t.Fatal("expected only the selected object metadata and its partial type")
							}
							masked = append(masked, maskedEvent{string(event.Type), row.Name, string(row.UID), row.ResourceVersion, row.Annotations["stage"], ""})
						}
					}
					if len(masked) != 3 || masked[2].Revision == "" || masked[2].Revision == original.ResourceVersion || masked[2].Revision == modified.ResourceVersion {
						t.Fatal("expected three events with a fresh deletion revision")
					}
					uid, secret := string(original.UID), "masked"
					if mode == "metadata" {
						secret = ""
					}
					want := []maskedEvent{
						{"ADDED", "visible", uid, original.ResourceVersion, "one", secret},
						{"MODIFIED", "visible", uid, modified.ResourceVersion, "two", secret},
						{"DELETED", "visible", uid, masked[2].Revision, "two", secret},
					}
					if !slices.Equal(masked, want) {
						t.Fatal("watch lost order, object identity, revisions or projection")
					}
				})
			}
		})
	}
}
