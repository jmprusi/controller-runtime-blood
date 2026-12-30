package conformance

import (
	"encoding/json"
	"testing"
)

func TestWebhookScheme(t *testing.T) {
	w, _, _ := startWebhook(t)
	const alpha = "lab.example/v1alpha1"
	fields := map[string]string{alpha: "greeting", betaVersion: "text", personVersion: "message"}
	objectAt := func(version, name string) object {
		p := greeting(name, "27", "hello", "peer.example/protect")
		p["apiVersion"] = version
		p["metadata"].(object)["annotations"] = object{"lab.example/keep": "value"}
		p["spec"] = object{fields[version]: "こんにちは 🩸 " + name, "more": []any{json.Number("9007199254740993"), false, nil, object{"greeting": "nested", "text": "keep", "message": "intact"}}}
		p["status"] = object{"greeting": "ready", "text": "unchanged"}
		return p
	}
	check := func(t *testing.T, target string, input []object, want ...object) {
		t.Helper()
		req := object{"uid": "mixed-reviews-" + t.Name(), "desiredAPIVersion": target, "objects": input}
		reply := w.review(t, convertPath, req)
		result, _ := reply["result"].(object)
		status := "Success"
		if want == nil {
			status = "Failure"
			want = []object{}
		}
		if result["status"] != status {
			t.Fatalf("expected %s conversion, got %v", status, result)
		}
		checkClientJSON(t, webhookJSON(t, reply["convertedObjects"]), string(webhookJSON(t, want)))
	}
	for name, target := range map[string]string{"alpha": alpha, "hub": personVersion, "beta": betaVersion} {
		t.Run("mixed-to-"+name, func(t *testing.T) {
			input := []object{objectAt(betaVersion, "one"), objectAt(alpha, "two"), objectAt(personVersion, "three")}
			check(t, target, input, objectAt(target, "one"), objectAt(target, "two"), objectAt(target, "three"))
		})
		for _, field := range []string{"spec", "value", "type"} {
			t.Run("reject-same-"+name+"-"+field, func(t *testing.T) {
				bad := objectAt(target, "bad")
				switch field {
				case "spec":
					delete(bad, "spec")
				case "value":
					delete(bad["spec"].(object), fields[target])
				case "type":
					bad["spec"].(object)[fields[target]] = 42
				}
				check(t, target, []object{objectAt(target, "good"), bad})
			})
		}
	}
	// A spoke-to-spoke conversion must not overwrite an existing value at
	// either step. Failure after the first object discards the entire batch.
	for _, route := range []struct{ name, from, to string }{{"upgrade", alpha, betaVersion}, {"downgrade", betaVersion, alpha}} {
		for _, field := range []string{"message", fields[route.to]} {
			t.Run("reject-"+route.name+"-"+field, func(t *testing.T) {
				bad := objectAt(route.from, "second")
				bad["spec"].(object)[field] = "already present"
				check(t, route.to, []object{objectAt(personVersion, "first"), bad, objectAt(alpha, "last")})
			})
		}
	}
	t.Run("reject-unknown-source", func(t *testing.T) {
		bad := objectAt(alpha, "bad")
		bad["apiVersion"] = "lab.example/v1alpha2"
		check(t, betaVersion, []object{objectAt(alpha, "good"), bad})
	})
	t.Run("reject-unknown-same", func(t *testing.T) {
		bad := objectAt(alpha, "bad")
		bad["apiVersion"] = "lab.example/v1alpha2"
		check(t, "lab.example/v1alpha2", []object{bad})
	})
}
