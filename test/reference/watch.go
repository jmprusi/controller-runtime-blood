package main

import (
	"context"
	"fmt"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Clean EOF resumes the last processed event. Expiry returns to the list loop.
func (r source) watch(ctx context.Context, version string, workers int) error {
	for {
		opts := &client.ListOptions{Raw: &metav1.ListOptions{
			ResourceVersion:     version,
			AllowWatchBookmarks: true,
		}}
		var stream watch.Interface
		var err error
		if r.binding != nil {
			stream = r.binding.watch(ctx, version, r.selector())
		} else {
			stream, err = r.Watch(ctx, &v1.ConfigMapList{}, client.InNamespace(r.namespace), client.MatchingLabels{enabled: "true"}, opts)
		}
		if apierrors.IsResourceExpired(err) || apierrors.IsGone(err) {
			return nil
		}
		if err != nil {
			return err
		}
		version, err = r.consume(ctx, version, stream, workers)
		if err != nil || version == "" {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (r source) consume(ctx context.Context, version string, stream watch.Interface, workers int) (string, error) {
	defer stream.Stop()
	q := workQueue{metrics: r.metrics, options: r.options}
	err := runQueue(ctx, &q, r.prepare, workers, stream.ResultChan(), func(event watch.Event) (bool, error) {
		if event.Type == watch.Error {
			err := apierrors.FromObject(event.Object)
			if apierrors.IsResourceExpired(err) || apierrors.IsGone(err) {
				if r.health != nil {
					r.health.setReady(r.id, false)
				}
				version = ""
				return false, nil // The cursor expired. Relist before opening another watch.
			}
			return false, err
		}
		var cm *Object
		switch item := event.Object.(type) {
		case *v1.ConfigMap:
			cm = typedObject(item)
		case *Object:
			cm = item
		}
		if cm == nil || cm.ResourceVersion == "" {
			return false, fmt.Errorf("expected watch event with resourceVersion")
		}
		switch event.Type {
		case watch.Added, watch.Modified:
			if err := r.observe(&q, cm); err != nil {
				return false, err
			}
		case watch.Deleted:
			if err := r.checkKey(cm); err != nil {
				return false, err
			}
			delete(r.store, client.ObjectKeyFromObject(cm))
		case watch.Bookmark:
			// Bookmark metadata contains only a resourceVersion.
		default:
			return false, fmt.Errorf("unexpected event type %q", event.Type)
		}
		version = cm.ResourceVersion
		return true, nil
	})
	return version, err
}
