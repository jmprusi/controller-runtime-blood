package main

import (
	"fmt"
	"iter"
	"maps"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// IndexedStore belongs to one informer. Callers must treat returned objects
// as immutable. The dispatcher is the sole writer of the name and UID indexes.
type IndexedStore struct {
	everyOwner bool // private to the owning dispatcher's child store
	resource   Resource
	objects    map[string]*Object
	owners     map[types.UID]map[string]*Object
}

func NewIndexedStore(resource Resource) *IndexedStore {
	return &IndexedStore{resource: resource, objects: map[string]*Object{}, owners: map[types.UID]map[string]*Object{}}
}

func ownerOf(obj *Object) *metav1.OwnerReference {
	var match *metav1.OwnerReference
	for i := range obj.OwnerReferences {
		ref := &obj.OwnerReferences[i]
		if ref.Controller == nil || !*ref.Controller {
			continue
		}
		if match != nil || ref.UID == "" || ref.Name == "" || ref.APIVersion == "" || ref.Kind == "" {
			return nil
		}
		match = ref
	}
	return match
}

// Use exactly the same owner set when indexing and following a watch
// edge. The public controller-only helpers retain their stricter contract.
func (s *IndexedStore) routingOwners(obj *Object) iter.Seq[*metav1.OwnerReference] {
	return func(yield func(*metav1.OwnerReference) bool) {
		if !s.everyOwner {
			if ref := ownerOf(obj); ref != nil {
				yield(ref)
			}
			return
		}
		for i := range obj.OwnerReferences {
			ref := &obj.OwnerReferences[i]
			if ref.Name != "" && ref.APIVersion != "" && ref.Kind != "" && ref.UID != "" && !yield(ref) {
				return
			}
		}
	}
}

func (s *IndexedStore) Get(name string) *Object { return s.objects[name] }

// ByControllerUID returns the names of all matching children in lexical order.
func (s *IndexedStore) ByControllerUID(uid types.UID) []string {
	names := slices.Sorted(maps.Keys(s.owners[uid]))
	if s.everyOwner {
		names = slices.DeleteFunc(names, func(name string) bool {
			ref := ownerOf(s.objects[name])
			return ref == nil || ref.UID != uid
		})
	}
	return names
}

func (s *IndexedStore) validate(obj *Object) error {
	if obj == nil || obj.APIVersion != s.resource.Version || obj.Kind != s.resource.Kind || !s.resource.acceptsNamespace(obj.Namespace) ||
		!validObjectName(obj.Name) || obj.ResourceVersion == "" {
		return fmt.Errorf("invalid %s informer object or resourceVersion", s.resource.Kind)
	}
	return nil
}

func (s *IndexedStore) Delete(name string) *Object {
	old := s.objects[name]
	if old != nil {
		delete(s.objects, name)
		for ref := range s.routingOwners(old) {
			delete(s.owners[ref.UID], name)
			if len(s.owners[ref.UID]) == 0 {
				delete(s.owners, ref.UID)
			}
		}
	}
	return old
}

func (s *IndexedStore) Put(obj *Object) error {
	if err := s.validate(obj); err != nil {
		return err
	}
	name := s.resource.key(obj.Namespace, obj.Name)
	s.Delete(name)
	s.objects[name] = obj
	for ref := range s.routingOwners(obj) {
		if s.owners[ref.UID] == nil {
			s.owners[ref.UID] = map[string]*Object{}
		}
		s.owners[ref.UID][name] = obj
	}
	return nil
}
