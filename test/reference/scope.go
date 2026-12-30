package main

import (
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// A selected scope describes a registration, never an API namespace. The
// order determines the order of its physical informer subscriptions.
func selectedScope(ns string) bool { return strings.Contains(ns, "+") }

func multiScope(ns string) bool { return ns == "*" || selectedScope(ns) }

func (r Resource) validateScope() error {
	if selectedScope(r.Namespace) {
		seen := map[string]bool{}
		for ns := range strings.SplitSeq(r.Namespace, "+") {
			if len(seen) == 32 || seen[ns] || len(validation.IsDNS1123Label(ns)) != 0 {
				return fmt.Errorf("expected 2..32 unique namespace labels separated by +")
			}
			seen[ns] = true
		}
	}
	if multiScope(r.Namespace) {
		r.Namespace = ""
	}
	return r.validate()
}

func (r Resource) acceptsNamespace(ns string) bool {
	if r.Namespace == "*" {
		return len(validation.IsDNS1123Label(ns)) == 0
	}
	if selectedScope(r.Namespace) {
		for member := range strings.SplitSeq(r.Namespace, "+") {
			if member == ns {
				return true
			}
		}
		return false
	}
	return ns == r.Namespace
}

// A cluster-scoped resource can own either scope. A namespaced owner
// must be watched in every namespace selected for its children.
func (r Resource) includesDependent(scope string) bool {
	if r.Namespace == "" {
		return true
	}
	if scope == "" {
		return false
	}
	if scope == "*" {
		return r.Namespace == "*"
	}
	for ns := range strings.SplitSeq(scope, "+") {
		if !r.acceptsNamespace(ns) {
			return false
		}
	}
	return true
}

func scopesOverlap(a, b string) bool {
	if a == "" || b == "" {
		return a == b
	}
	if a == "*" || b == "*" {
		return true
	}
	scope := Resource{Namespace: a}
	for member := range strings.SplitSeq(b, "+") {
		if scope.acceptsNamespace(member) {
			return true
		}
	}
	return false
}

// Name-only indexes stay compatible for single-namespace and cluster scopes.
func (r Resource) key(ns, name string) string {
	if multiScope(r.Namespace) {
		return ns + "/" + name
	}
	return name
}

// Resolve the scope before removing the namespace segment. This rejects
// both wildcard and selected scopes on cluster-scoped resources.
func (r Resource) collectionPath(list *metav1.APIResourceList) (string, error) {
	op := operation{verb: "reconcile", version: r.Version, kind: r.Kind, namespace: r.Namespace}
	path, err := resourcePath(list, op)
	if err != nil || !multiScope(r.Namespace) {
		return path, err
	}
	return strings.Replace(path, "/namespaces/"+r.Namespace+"/", "/", 1), nil
}

// LIST and WATCH use the bound collection. Individual reads and writes must
// address the specific namespace carried by the validated key.
func (b *Binding) objectPath(key client.ObjectKey) (string, error) {
	if !b.resource.acceptsNamespace(key.Namespace) || !validObjectName(key.Name) {
		return "", fmt.Errorf("invalid key %s for %s", key, b.resource.Kind)
	}
	if !multiScope(b.resource.Namespace) {
		return b.path + "/" + key.Name, nil
	}
	prefix := discoveryPath(b.resource.Version)
	plural, ok := strings.CutPrefix(b.path, prefix+"/")
	if !ok || len(validation.IsDNS1035Label(plural)) != 0 {
		return "", fmt.Errorf("invalid collection path for %s", b.resource.Kind)
	}
	return prefix + "/namespaces/" + key.Namespace + "/" + plural + "/" + key.Name, nil
}
