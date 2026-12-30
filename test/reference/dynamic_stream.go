package main

import (
	"context"
	"fmt"
	"sync"
)

// Each slot gets one worker on first use. A replacement can be queued while
// cancellation unwinds the previous generation, but cannot run ahead of it.
func (m Manager) startDynamic(ctx context.Context, registry *dynamicRegistry, bindings [][]*Binding, subscribers []*subscription, group *sync.WaitGroup, cancel context.CancelCauseFunc) {
	run := func(index int, wake <-chan struct{}) {
		for {
			select {
			case <-ctx.Done():
				return
			case <-wake:
			}
			request, ok := registry.take(index)
			if !ok || request.ctx.Err() != nil {
				continue
			}
			api := bindings[request.id][0].api
			err := runDynamic(request.ctx, api, request, registry, subscribers, m.WatchList)
			if err != nil && registry.current(index, request.generation) {
				cancel(fmt.Errorf("controller %s: dynamic %s: %w", m.controllers[request.id].name, request.resource.Kind, err))
				return
			}
		}
	}
	group.Go(func() {
		var slots [maxDynamicSources]chan struct{}
		for {
			select {
			case <-ctx.Done():
				return
			case index := <-registry.requests:
				wake := slots[index]
				if wake == nil {
					wake = make(chan struct{}, 1)
					slots[index] = wake
					group.Go(func() { run(index, wake) })
				}
				// A wake always reads the latest reserved generation.
				select {
				case wake <- struct{}{}:
				default:
				}
			}
		}
	})
}

// Reuse the requesting controller's authenticated client and configured
// secondary LIST/WATCH path. Publish complete snapshots, including misses,
// before notifying dependents through their own bounded dispatcher channels.
func runDynamic(ctx context.Context, api *apiClient, request dynamicRequest, registry *dynamicRegistry, subscribers []*subscription, watchList bool) error {
	target := request.resource
	if err := target.validate(); err != nil {
		return err
	}
	path, err := api.resolve(ctx, operation{verb: "reconcile", version: target.Version, kind: target.Kind, namespace: target.Namespace})
	if err != nil {
		return err
	}
	b := Binding{
		api: api, resource: target, path: path, metadataOnly: request.metadataOnly,
		stripManagedFields: request.stripManagedFields, noBookmarks: request.noBookmarks, selectors: request.selectors,
		transform: request.transform,
	}
	const secondary = 1
	var publishErr error
	emit := func(u informerUpdate) bool {
		var triggers []dynamicTrigger
		triggers, publishErr = registry.publish(request.index, request.generation, u)
		if publishErr != nil {
			return false
		}
		return registry.fanout(ctx, subscribers, triggers)
	}
	if watchList {
		initial := func(items []*Object) bool { return emit(informerUpdate{items: items}) }
		if err := b.watchListFeed(ctx, secondary, initial, emit); err != nil {
			return err
		}
		return publishErr
	}
	items, version, err := b.snapshot(ctx, secondary)
	if err != nil {
		return err
	}
	if !emit(informerUpdate{items: items, version: version}) {
		return publishErr
	}
	if err := b.stream(ctx, secondary, version, emit); err != nil {
		return err
	}
	return publishErr
}
