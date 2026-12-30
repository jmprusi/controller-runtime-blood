package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// RequestSource starts once the registration's initial snapshots are ready.
// Returning nil ends only this producer. A failure stops the manager. A
// source must respect ctx.Done and join any goroutines it starts.
type RequestSource func(context.Context, RequestEmitter) error

// RequestEmitter injects keys into one registration's bounded event stream.
// It is safe for concurrent use during the source callback.
type RequestEmitter struct {
	ctx        context.Context
	controller string
	resource   Resource
	updates    chan<- informerUpdate
	reader     *CacheReader
}

func (e RequestEmitter) Controller() string { return e.controller }
func (e RequestEmitter) Resource() Resource { return e.resource }

// CacheReader exposes the registration's synced static feeds for the
// duration of this source. An application producer has no observed root
// with which to acquire or borrow a reconciler's dynamic subscriptions.
// A source started without a shared cache has no reader.
func (e RequestEmitter) CacheReader() *CacheReader {
	if e.reader == nil {
		return nil
	}
	reader := *e.reader.attempt(e.ctx)
	reader.dynamic = nil
	reader.root = dynamicTrigger{}
	reader.pins = nil
	return &reader
}

type emittedRequest struct {
	key      client.ObjectKey
	priority int32
}

// Emit accepts a concrete key even when absent from the source's cache.
// Once submitted it has the same deduplication and backoff as a watch key.
func (e RequestEmitter) Emit(key client.ObjectKey, priority int32) error {
	if !e.resource.acceptsNamespace(key.Namespace) || !validObjectName(key.Name) {
		return fmt.Errorf("invalid request key for %s", e.controller)
	}
	if err := e.ctx.Err(); err != nil {
		return err
	}
	select {
	case e.updates <- informerUpdate{request: &emittedRequest{key: key, priority: priority}}:
		return nil
	case <-e.ctx.Done():
		return e.ctx.Err()
	}
}

func runRequestSource(ctx context.Context, controller string, resource Resource, updates chan<- informerUpdate,
	reader *CacheReader, source RequestSource, dispatch func(context.Context) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	var producer sync.WaitGroup
	defer func() { cancel(nil); producer.Wait() }()
	producer.Go(func() {
		child, stop := context.WithCancel(ctx)
		defer stop()
		emit := RequestEmitter{ctx: child, controller: controller, resource: resource, updates: updates, reader: reader}
		if err := source(child, emit); err != nil {
			cancel(fmt.Errorf("request source: %w", err))
		}
	})
	err := dispatch(ctx)
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return err
}

func requestKey(resource Resource, arg string) (client.ObjectKey, error) {
	key := client.ObjectKey{Namespace: resource.Namespace, Name: arg}
	if multiScope(resource.Namespace) {
		key.Namespace, key.Name, _ = strings.Cut(arg, "/")
	}
	if !resource.acceptsNamespace(key.Namespace) || !validObjectName(key.Name) {
		return client.ObjectKey{}, fmt.Errorf("invalid --enqueue-key for scope %q", resource.Namespace)
	}
	return key, nil
}

func scheduledRequests(keys []client.ObjectKey, after time.Duration) RequestSource {
	return func(ctx context.Context, emit RequestEmitter) error {
		if after > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(after):
			}
		}
		for _, key := range keys {
			if err := emit.Emit(key, 0); err != nil {
				return err
			}
		}
		return nil
	}
}
