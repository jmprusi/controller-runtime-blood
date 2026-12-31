//go:build envtest

package integration

import (
	"bytes"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer/protobuf"
	"k8s.io/client-go/kubernetes/scheme"
)

func TestKubernetesProtobufActions(t *testing.T) { exerciseGeneratedActions(t, true) }
func TestKubernetesProtobufSubresourceActions(t *testing.T) {
	exerciseGeneratedSubresourceActions(t, true)
}

// Never print a request or response body. The subresource fixture includes
// an ephemeral service account token, which stays inside the local gateway.
func actionWireDocument(t *testing.T, headers http.Header, stream *io.ReadCloser) []byte {
	t.Helper()
	data, err := io.ReadAll(*stream)
	(*stream).Close()
	*stream = io.NopCloser(bytes.NewReader(data))
	if err != nil {
		t.Error("could not read local action message")
		return nil
	}
	media, _, err := mime.ParseMediaType(headers.Get("Content-Type"))
	if err != nil || media != runtime.ContentTypeProtobuf || !bytes.HasPrefix(data, []byte("k8s\x00")) {
		t.Errorf("expected a protobuf action, got %q", headers.Get("Content-Type"))
		return nil
	}
	codec := protobuf.NewSerializer(scheme.Scheme, scheme.Scheme)
	obj, gvk, err := codec.Decode(data, nil, nil)
	if err != nil || gvk == nil {
		t.Error("could not decode the expected action envelope")
		return nil
	}
	obj.GetObjectKind().SetGroupVersionKind(*gvk)
	doc, err := json.Marshal(obj)
	if err != nil {
		t.Error("could not project the decoded action")
		return nil
	}
	return doc
}

func checkActionAccept(t *testing.T, r *http.Request) {
	t.Helper()
	if strings.ReplaceAll(r.Header.Get("Accept"), " ", "") != protobufAccept {
		t.Errorf("unexpected action Accept %q", r.Header.Get("Accept"))
	}
	r.Header.Set("Accept-Encoding", "identity")
}

func checkTopAction(t *testing.T, path string, data []byte, reply bool) {
	t.Helper()
	var header metav1.TypeMeta
	if json.Unmarshal(data, &header) != nil {
		t.Errorf("missing wire action type on %s", path)
		return
	}
	kind := map[string]string{
		"bindings": "Binding", "selfsubjectreviews": "SelfSubjectReview", "tokenreviews": "TokenReview",
		"subjectaccessreviews": "SubjectAccessReview", "localsubjectaccessreviews": "LocalSubjectAccessReview",
		"selfsubjectrulesreviews": "SelfSubjectRulesReview", "selfsubjectaccessreviews": "SelfSubjectAccessReview",
	}[path[strings.LastIndexByte(path, '/')+1:]]
	version := "authorization.k8s.io/v1"
	if kind == "Binding" {
		version = "v1"
		if reply {
			kind = "Status"
		}
	}
	if kind == "SelfSubjectReview" || kind == "TokenReview" {
		version = "authentication.k8s.io/v1"
	}
	if kind == "" || header.Kind != kind || header.APIVersion != version {
		t.Errorf("unexpected type %s %s on %s", header.APIVersion, header.Kind, path)
	}
}
