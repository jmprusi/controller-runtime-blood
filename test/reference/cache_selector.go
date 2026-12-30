package main

import (
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/labels"
)

// Compile once per count policy. The selector filters local reads only. A
// watch must still report changes to objects leaving or entering the match.
type cacheSelectors map[string]labels.Selector

func (s cacheSelectors) add(spec string) error {
	name, raw, ok := strings.Cut(spec, ",")
	if !ok || name == "" {
		return fmt.Errorf("expected --cache-selector=CONTROLLER,SELECTOR")
	}
	if s[name] != nil {
		return fmt.Errorf("duplicate --cache-selector for %s", name)
	}
	selector, err := labels.Parse(raw)
	if err != nil {
		return fmt.Errorf("controller %s: invalid cache selector: %w", name, err)
	}
	if selector.Empty() {
		return fmt.Errorf("controller %s: empty cache selector", name)
	}
	s[name] = selector
	return nil
}
