package main

import (
	"crypto/sha256"
	"encoding/json"
	"maps"
	"net/http"

	"go.yaml.in/yaml/v3"
	"golang.org/x/net/http/httpguts"
	"k8s.io/client-go/transport"
)

// Keep the selected subject immutable, separate from the credentials that
// authenticate the underlying request. Only the digest enters cache keys.
type kubeSubject struct {
	spec   transport.ImpersonationConfig
	digest [sha256.Size]byte
}

func subjectASCII(s string, key bool) bool {
	if len(s) == 0 || len(s) > 256 || key && len(s) > 128 || s[0] == ' ' || s[len(s)-1] == ' ' {
		return false
	}
	for i := range len(s) {
		b := s[i]
		if b < 32 || b > 126 || key && b >= 'A' && b <= 'Z' {
			return false
		}
	}
	return true
}

func subjectValues(node *yaml.Node, remaining int) ([]string, error) {
	if node.Kind != yaml.SequenceNode || len(node.Content) == 0 || len(node.Content) > remaining {
		return nil, errKubeconfig
	}
	out := make([]string, 0, len(node.Content))
	for _, entry := range node.Content {
		if entry.Kind != yaml.ScalarNode || entry.Tag != "!!str" || !subjectASCII(entry.Value, false) {
			return nil, errKubeconfig
		}
		out = append(out, entry.Value)
	}
	return out, nil
}

// Count each HTTP/1 field including ": " and CRLF, even for HTTP/2.
// client-go escapes every non-token byte and '%' in extra header keys.
func subjectWireBytes(s transport.ImpersonationConfig) int {
	size := len(transport.ImpersonateUserHeader) + len(s.UserName) + 4
	if s.UID != "" {
		size += len(transport.ImpersonateUIDHeader) + len(s.UID) + 4
	}
	for _, group := range s.Groups {
		size += len(transport.ImpersonateGroupHeader) + len(group) + 4
	}
	for key, values := range s.Extra {
		n := len(transport.ImpersonateUserExtraHeaderPrefix) + len(key)
		for i := range len(key) {
			if key[i] == '%' || !httpguts.ValidHeaderFieldName(key[i:i+1]) {
				n += 2
			}
		}
		for _, value := range values {
			size += n + len(value) + 4
		}
	}
	return size
}

// Return an independent credential record so selecting the same context
// again, with or without the explicit grant, never mutates the source.
func splitKubeSubject(user kubeEntry) (kubeEntry, *kubeSubject, error) {
	spec := transport.ImpersonationConfig{UserName: user.text("as")}
	if !subjectASCII(spec.UserName, false) {
		return kubeEntry{}, nil, errKubeconfig
	}
	if user.kubeFields["as-uid"] != nil {
		spec.UID = user.text("as-uid")
		if !subjectASCII(spec.UID, false) {
			return kubeEntry{}, nil, errKubeconfig
		}
	}
	if groups := user.kubeFields["as-groups"]; groups != nil {
		values, err := subjectValues(groups, 32)
		if err != nil {
			return kubeEntry{}, nil, errKubeconfig
		}
		spec.Groups = values
	}
	if node := user.kubeFields["as-user-extra"]; node != nil {
		pairs := kubeMap(node)
		if len(pairs) == 0 || len(pairs) > 16 {
			return kubeEntry{}, nil, errKubeconfig
		}
		spec.Extra = make(map[string][]string, len(pairs))
		remaining := 32
		for key, node := range pairs {
			if !subjectASCII(key, true) {
				return kubeEntry{}, nil, errKubeconfig
			}
			values, err := subjectValues(node, remaining)
			if err != nil {
				return kubeEntry{}, nil, errKubeconfig
			}
			remaining -= len(values)
			spec.Extra[key] = values
		}
	}
	if subjectWireBytes(spec) > 8192 {
		return kubeEntry{}, nil, errKubeconfig
	}
	// Sorted map keys, preserving value order, boundaries and duplicates.
	encoded, err := json.Marshal(spec)
	if err != nil {
		return kubeEntry{}, nil, errKubeconfig
	}
	user.kubeFields = maps.Clone(user.kubeFields)
	for _, key := range []string{"as", "as-uid", "as-groups", "as-user-extra"} {
		delete(user.kubeFields, key)
	}
	return user, &kubeSubject{spec: spec, digest: sha256.Sum256(encoded)}, nil
}

// Preserve the client-go transport when a managed watch pins a certificate
// generation or a followed log stream needs its own header timeout.
type subjectTransport struct {
	http.RoundTripper
	subject *kubeSubject
	inner   http.RoundTripper
}

func withSubject(inner http.RoundTripper, subject *kubeSubject) http.RoundTripper {
	if subject == nil {
		return inner
	}
	return &subjectTransport{RoundTripper: transport.NewImpersonatingRoundTripper(subject.spec, inner), subject: subject, inner: inner}
}

func splitSubjectTransport(rt http.RoundTripper) (http.RoundTripper, *kubeSubject) {
	if t, ok := rt.(*subjectTransport); ok {
		return t.inner, t.subject
	}
	return rt, nil
}

func (t *subjectTransport) CloseIdleConnections() {
	if inner, ok := t.inner.(interface{ CloseIdleConnections() }); ok {
		inner.CloseIdleConnections()
	}
}
