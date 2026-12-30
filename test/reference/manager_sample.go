package main

import (
	"fmt"
	"strings"
)

// These are the example application's policies. The Manager API accepts
// arbitrary controllers and is independent of the sample resource schemas.
func (m *Manager) registerSample(spec string) error {
	parts := strings.Split(spec, ",")
	if len(parts) != 5 || parts[3] == "" {
		return fmt.Errorf("expected --controller=NAME,API_VERSION,KIND,NAMESPACE,POLICY")
	}
	name := parts[0]
	resource := Resource{Version: parts[1], Kind: parts[2], Namespace: parts[3]}
	if resource.Namespace == "-" {
		resource.Namespace = ""
	}
	var policy Controller
	switch parts[4] {
	case "requests":
		if !m.Options.Cache {
			return fmt.Errorf("manager requests policy requires --cache")
		}
		if m.Options.VerifyAfter != 0 && !m.Options.Watch {
			return fmt.Errorf("requests verification requires --watch")
		}
		// Multiple read-only callbacks may observe the same collection.
		policy = Controller{Name: "requests/" + name, Request: readKey(m.Options.VerifyAfter)}
	case "greeting":
		if !m.Options.Cache || resource.Version != "lab.example/v1" || resource.Kind != "Greeting" || resource.Namespace == "" {
			return fmt.Errorf("greeting requires --cache and a namespaced lab.example/v1 Greeting")
		}
		if m.Options.VerifyAfter != 0 {
			return fmt.Errorf("greeting does not use --verify-after-ms")
		}
		policy = Controller{Name: "greeting", Operator: greetingPolicy{}.reconcile}
	default:
		var err error
		policy, err = sampleController(parts[4])
		if err != nil {
			return fmt.Errorf("controller %s: %w", name, err)
		}
		policy.pureDesired = true
	}
	return m.Register(name, resource, policy)
}
