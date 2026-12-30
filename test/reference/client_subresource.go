package main

import (
	"fmt"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
)

func (op operation) validateNameAndSubresource() error {
	list := op.verb == "list" || op.verb == "watch" || op.verb == "delete-collection"
	named := !list && (op.verb != "create" || op.subresource != "")
	if (named && !validObjectName(op.name)) || (!named && op.name != "") {
		return fmt.Errorf("invalid --name for %s", op.verb)
	}
	if !op.status && op.subresource == "" {
		return nil
	}
	if list || op.verb == "delete" || (op.status && op.subresource != "") {
		return fmt.Errorf("invalid subresource options for %s", op.verb)
	}
	if op.status || op.subresource == "status" {
		if op.verb == "create" {
			return fmt.Errorf("cannot create status")
		}
		return nil
	}
	if len(validation.IsDNS1035Label(op.subresource)) > 0 {
		return fmt.Errorf("invalid subresource")
	}
	switch op.subresource {
	case "exec", "attach", "portforward", "proxy", "log":
		return fmt.Errorf("expected a JSON object subresource")
	}
	return nil
}

// The path always belongs to the parent resource. A subresource can have
// a distinct GroupVersionKind for its request body, e.g. autoscaling/v1 Scale.
type resourceTarget struct {
	path, version, kind string
}

// A miss is distinct from a malformed, ambiguous or unsupported target.
// Only this local lookup outcome can authorize another discovery request.
type discoveryMiss struct{ error }

func resolveResource(list *metav1.APIResourceList, op operation) (resourceTarget, error) {
	var root *metav1.APIResource
	for i := range list.APIResources {
		item := &list.APIResources[i]
		if item.Kind != op.kind || strings.Contains(item.Name, "/") {
			continue
		}
		if root != nil || len(validation.IsDNS1035Label(item.Name)) != 0 {
			return resourceTarget{}, fmt.Errorf("invalid or ambiguous resource for %s", op.kind)
		}
		root = item
	}
	if root == nil {
		return resourceTarget{}, &discoveryMiss{fmt.Errorf("kind %s not found in %s", op.kind, op.version)}
	}
	if !root.Namespaced && op.namespace != "" {
		return resourceTarget{}, fmt.Errorf("%s is cluster-scoped", op.kind)
	}
	if root.Namespaced && op.namespace == "" && op.verb != "list" && op.verb != "watch" {
		return resourceTarget{}, fmt.Errorf("%s requires --namespace", op.kind)
	}
	prefix := discoveryPath(op.version)
	if op.namespace != "" {
		prefix += "/namespaces/" + op.namespace
	}
	path := prefix + "/" + root.Name
	if op.name != "" {
		path += "/" + op.name
	}
	target := resourceTarget{path: path, version: op.version, kind: op.kind}
	if !op.status && op.subresource == "" {
		return target, nil
	}
	if err := op.validateNameAndSubresource(); err != nil {
		return resourceTarget{}, err
	}
	sub := op.subresource
	if op.status {
		sub = "status"
	}
	var match *metav1.APIResource
	for i := range list.APIResources {
		item := &list.APIResources[i]
		if item.Name != root.Name+"/"+sub {
			continue
		}
		if match != nil || item.Namespaced != root.Namespaced {
			return resourceTarget{}, fmt.Errorf("invalid or ambiguous subresource %s", sub)
		}
		match = item
	}
	if match == nil {
		return resourceTarget{}, &discoveryMiss{fmt.Errorf("%s has no %s subresource", op.kind, sub)}
	}
	target.path += "/" + sub
	verb := op.verb
	if verb == "apply" {
		verb = "patch"
	}
	if (sub != "status" || len(match.Verbs) != 0) && !slices.Contains(match.Verbs, verb) {
		return resourceTarget{}, fmt.Errorf("subresource %s does not advertise %s", sub, verb)
	}
	if sub == "status" {
		if match.Kind != op.kind {
			return resourceTarget{}, fmt.Errorf("unexpected status kind")
		}
		return target, nil
	}
	gv, err := schema.ParseGroupVersion(op.version)
	if err != nil {
		return resourceTarget{}, err
	}
	if match.Group != "" {
		gv.Group = match.Group
	}
	if match.Version != "" {
		gv.Version = match.Version
	}
	if len(validation.IsDNS1123Label(gv.Version)) != 0 {
		return resourceTarget{}, fmt.Errorf("invalid subresource version")
	}
	target.version, target.kind = gv.String(), match.Kind
	if err := validateKind(operation{version: target.version, kind: target.kind}); err != nil {
		return resourceTarget{}, err
	}
	return target, nil
}
