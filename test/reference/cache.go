package main

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// The dispatcher owns this map. The list and watch decoders hand off immutable
// objects. Workers copy metadata before editing. PATCH responses never enter the map.
type source struct {
	Mirror
	namespace string
	store     map[client.ObjectKey]*Object // nil preserves the live-read path
	versions  map[client.ObjectKey]string  // seed-local, never retained by workers
}

func (s source) canCompactSeed() bool {
	if s.store == nil || s.options.Watch || s.reader != nil || len(s.controllers) == 0 {
		return false
	}
	for _, c := range s.controllers {
		if !c.pureDesired || c.readsCache() || c.Filter != nil || c.Eligible != nil {
			return false
		}
	}
	return true
}

func (s source) checkKey(cm *Object) error {
	var valid bool
	if s.binding == nil {
		valid = cm.Namespace == s.namespace && s.namespace != "*" && len(validation.IsDNS1123Subdomain(cm.Name)) == 0
	} else {
		valid = s.binding.resource.acceptsNamespace(cm.Namespace) && validObjectName(cm.Name)
	}
	if !valid {
		return fmt.Errorf("invalid key %s", client.ObjectKeyFromObject(cm))
	}
	return nil
}

// Equivalent to controller-runtime's low priority for initial LIST and
// unchanged sync notifications. Explicit priority policies always win.
func (s source) initialPriority() int32 {
	if s.binding == nil || !s.options.Watch || s.options.PriorityAnnotation != "" {
		return 0
	}
	for _, controller := range s.controllers {
		if controller.Priority != nil {
			return 0
		}
	}
	return -100
}

func (s source) priority(q *workQueue, obj *Object) int32 {
	var priority int32
	var provided bool
	for _, controller := range s.controllers {
		if controller.Priority != nil {
			value := controller.Priority(obj)
			if !provided || value > priority {
				priority = value
			}
			provided = true
		}
	}
	if provided {
		return priority
	}
	return q.priority(obj)
}

func (s source) observe(q *workQueue, cm *Object) error {
	_, err := s.observeEvent(q, ObjectEvent{Kind: EventInitial, New: cm})
	return err
}

// Report admission separately from annotation drift. Root-driven route
// changes must honor the same predicate without calling it a second time.
func (s source) observeEvent(q *workQueue, event ObjectEvent) (bool, error) {
	cm := event.New
	if err := s.checkKey(cm); err != nil {
		return false, err
	}
	if q.snapshots != nil && cm.UID == "" {
		return false, errors.New("concurrent snapshot requires a UID")
	}
	key := client.ObjectKeyFromObject(cm)
	filtered := s.eventFilter() != nil
	if s.store != nil || filtered {
		if cm.ResourceVersion == "" {
			return false, fmt.Errorf("missing resourceVersion for %s", key)
		}
		// In live-read mode the informer index supplies event.Old. The
		// worker store stays nil so admitted keys still perform live GETs.
		previous := s.store[key]
		compact := s.versions != nil && previous == nil
		if compact && len(s.versions) != 0 {
			if rv, ok := s.versions[key]; ok {
				delete(s.versions, key)
				if rv == cm.ResourceVersion {
					// The duplicate may itself drift. Keep it as the full
					// comparison baseline, without admitting this event.
					s.store[key] = cm
					return true, nil
				}
			}
		}
		if !compact && s.store != nil {
			s.store[key] = cm
		}
		if !s.matches(event) {
			return false, nil
		}
		if filtered {
			// A rejected event may already have introduced drift. Compare
			// an admitted notification with desired state, not that event.
			previous = nil
		}
		changed, err := s.changed(previous, cm)
		if compact {
			if err == nil && !changed && q.keys[key] == nil {
				// A later drift necessarily differs from a converged pair
				// (want == have) or replaces an ineligible object. Only the
				// opaque revision is needed to recognize exact duplicates.
				s.versions[key] = cm.ResourceVersion
				return true, nil
			}
			s.store[key] = cm
		}
		if err != nil {
			// Let the worker classify a per-object policy failure. The
			// transport and envelope have already passed input validation.
			if !s.options.IsolateErrors && !errors.Is(err, reconcile.TerminalError(nil)) {
				return false, err
			}
		} else if !changed {
			// A metadata-only update can raise an already pending key.
			// It must never start work on an otherwise idle object.
			if q.keys[key] != nil && s.accepts(cm) {
				q.raise(key, s.priority(q, cm))
			} else if q.concurrentPriority != nil && q.snapshots != nil && s.accepts(cm) {
				q.raiseSnapshot(key, cm.UID, s.priority(q, cm))
			}
			return true, nil
		}
	} else if len(s.controllers) != 0 && s.controllers[0].Operator != nil && !s.accepts(cm) {
		return false, nil
	}
	q.offerObject(cm, s.priority(q, cm), false)
	return true, nil
}

// Capture the latest object when a worker becomes available. A retry sees
// the authoritative API state, even if a watch notification is still in flight.
type attemptFunc func(context.Context) (reconcile.Result, error)

func (s source) prepare(key client.ObjectKey, retry bool, uid types.UID) attemptFunc {
	// The key itself is the work item. Neither eviction nor a replacement
	// invalidates a request, including an already scheduled retry.
	if name := s.options.requestController; name != "" {
		resource := s.binding.resource
		resource.Namespace = key.Namespace
		req := Request{Controller: name, Resource: resource, Name: key.Name, MetadataOnly: s.binding.metadataOnly}
		return func(ctx context.Context) (reconcile.Result, error) {
			current, reader := s.reader.attempt(ctx).forRequest(req)
			if state, ok := ctx.Value(completionKey{}).(*completion); ok {
				current.Priority = state.priority
			}
			if reader != nil && reader.dynamic != nil {
				defer reader.releaseRequest()
			}
			return s.controllers[0].Request(ctx, current, s.binding.operatorClient(), reader)
		}
	}
	if s.store != nil {
		cm := s.store[key]
		if !s.accepts(cm) {
			return nil
		}
		if uid != "" && uid != cm.UID {
			// A pending child request can coalesce with a new root of the
			// same name. Only the replacement's own drift can authorize it.
			changed, err := s.changed(nil, cm)
			if err != nil {
				return func(context.Context) (reconcile.Result, error) { return reconcile.Result{}, err }
			}
			if !changed {
				return nil
			}
			uid = ""
			if retry {
				uid = cm.UID
			}
		}
		if !retry && uid == "" {
			return func(ctx context.Context) (reconcile.Result, error) { return s.Mirror.apply(ctx, cm) }
		}
	}
	return func(ctx context.Context) (reconcile.Result, error) {
		if uid != "" {
			return s.live(ctx, key, uid)
		}
		return s.Mirror.Reconcile(ctx, reconcile.Request{NamespacedName: key})
	}
}
