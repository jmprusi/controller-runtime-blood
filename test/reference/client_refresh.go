package main

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Return the same snapshot used for resolution so all-namespace list and
// watch validation cannot race a concurrent change to discovery scope.
func (c *apiClient) resolveTarget(ctx context.Context, op operation) (resourceTarget, *metav1.APIResourceList, error) {
	if c.refreshOnMiss {
		if slot := c.discovered.slot(op.version); slot != nil {
			if cached := slot.Load(); cached != nil {
				target, err := resolveResource(cached, op)
				if _, missing := err.(*discoveryMiss); !missing {
					return target, cached, err
				}
				list, err := c.refreshDiscovery(ctx, slot, cached)
				if err != nil {
					return resourceTarget{}, nil, err
				}
				target, err = resolveResource(list, op)
				return target, list, err
			}
		}
	}
	// A cold cache already requires a discovery GET. Never fetch it twice.
	list, err := c.discover(ctx, op.version)
	if err != nil {
		return resourceTarget{}, nil, err
	}
	target, err := resolveResource(list, op)
	return target, list, err
}

func (c *apiClient) refreshDiscovery(ctx context.Context, slot *discoverySlot, cached *metav1.APIResourceList) (*metav1.APIResourceList, error) {
	select {
	case slot.refreshing <- struct{}{}:
		defer func() { <-slot.refreshing }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if current := slot.Load(); current != cached {
		return current, nil
	}
	list, err := c.fetchDiscovery(ctx, cached.GroupVersion)
	if err != nil {
		return nil, err
	}
	// An explicit invalidation detaches this slot, so a late response can
	// never overwrite the newly established cache entry.
	slot.CompareAndSwap(cached, list)
	return slot.Load(), nil
}
