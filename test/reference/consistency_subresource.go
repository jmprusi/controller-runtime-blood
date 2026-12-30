package main

import (
	"context"
	"fmt"
)

// The queue and cache key are always those of the parent. The returned
// object can use the parent's kind or the Scale representation instead.
type subresourceWrite struct {
	write                *cacheWrite
	target               resourceTarget
	namespace, name, uid string
}

func (r *CacheReader) beginSubresource(ctx context.Context, op operation, target resourceTarget, body []byte) (*subresourceWrite, error) {
	if op.verb != "update" && op.verb != "patch" && op.verb != "apply" {
		return nil, nil
	}
	same := target.version == op.version && target.kind == op.kind
	scale := op.subresource == "scale" && target.version == "autoscaling/v1" && target.kind == "Scale"
	if !same && !scale {
		return nil, nil
	}
	op.subresource = ""
	w, err := r.beginRequest(ctx, &op, body)
	if err != nil || w == nil {
		return nil, err
	}
	sub := &subresourceWrite{write: w, target: target, namespace: op.namespace, name: op.name}
	// A JSON Patch is an array, not an object carrying a metadata guard.
	if op.patchType != "json" {
		doc, err := childJSON(body)
		if err != nil {
			return nil, w.finish(nil, err)
		}
		meta, _ := doc["metadata"].(map[string]any)
		if uid, ok := meta["uid"]; ok {
			sub.uid, _ = uid.(string)
			if sub.uid == "" {
				return nil, w.finish(nil, fmt.Errorf("invalid subresource UID"))
			}
		}
	}
	return sub, nil
}

func (s *subresourceWrite) finish(raw []byte, err error) error {
	var floor writeFloor
	if err == nil {
		op := operation{kind: s.target.kind, version: s.target.version, namespace: s.namespace, name: s.name}
		obj, decodeErr := appliedObject(op, nil, raw)
		switch {
		case decodeErr != nil || s.uid != "" && string(obj.UID) != s.uid:
			err = fmt.Errorf("unexpected subresource write acknowledgement identity")
		case cacheRevision(obj.ResourceVersion) == 0:
			err = fmt.Errorf("read-your-writes requires a positive numeric resourceVersion")
		default:
			floor.revision = cacheRevision(obj.ResourceVersion)
		}
	}
	return s.write.release(s.write.key, floor, err)
}
