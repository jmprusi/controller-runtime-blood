package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
)

// A path starts with a bare field. A step is .field, [*], or ["key"]
// with a Kubernetes qualified name. No valid bare or literal key is "*",
// so the compiled representation can reserve it for array expansion.
func parseFieldPath(path string) ([]string, error) {
	var steps []string
	bad := func() ([]string, error) { return nil, fmt.Errorf("invalid mapping field %q", path) }
	for i := 0; ; {
		start := i
		for i < len(path) && fieldByte(path[i]) {
			i++
		}
		if i == start {
			return bad()
		}
		steps = append(steps, path[start:i])
		for i < len(path) && path[i] == '[' {
			switch {
			case strings.HasPrefix(path[i:], "[*]"):
				steps = append(steps, "*")
				i += 3
			case strings.HasPrefix(path[i:], `["`):
				i += 2
				n := strings.IndexByte(path[i:], '"')
				if n <= 0 || !strings.HasPrefix(path[i+n:], `"]`) || len(validation.IsQualifiedName(path[i:i+n])) != 0 {
					return bad()
				}
				steps = append(steps, path[i:i+n])
				i += n + 2
			default:
				return bad()
			}
		}
		if i == len(path) {
			return steps, nil
		}
		if path[i] != '.' {
			return bad()
		}
		i++
	}
}

func fieldByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_'
}

func fieldKeys(path string) (KeyFunc, error) {
	fields, err := parseFieldPath(path)
	if err != nil {
		return nil, err
	}
	if len(fields) == 2 && fields[0] == "metadata" && fields[1] == "name" {
		return func(obj *Object) []string { return []string{obj.Name} }, nil
	}
	return func(obj *Object) []string {
		// Traverse one step at a time in document order. An absent field or
		// wrong type prunes only that branch. Keep duplicates for callers
		// that select a first value; indexes already deduplicate their keys.
		decoder := json.NewDecoder(bytes.NewReader(obj.Raw))
		decoder.UseNumber()
		var root any
		if err := decoder.Decode(&root); err != nil {
			return nil
		}
		nodes := []any{root}
		var next []any
		for _, field := range fields {
			for _, node := range nodes {
				if field == "*" {
					items, _ := node.([]any)
					next = append(next, items...)
				} else if row, ok := node.(map[string]any); ok && row[field] != nil {
					next = append(next, row[field])
				}
			}
			if len(next) == 0 {
				return nil
			}
			nodes, next = next, nodes[:0]
		}
		var result []string
		add := func(value any) {
			if str, ok := value.(string); ok && str != "" {
				result = append(result, str)
			}
		}
		for _, leaf := range nodes {
			if values, ok := leaf.([]any); ok {
				for _, value := range values {
					add(value)
				}
			} else {
				add(leaf)
			}
		}
		return result
	}, nil
}
