package main

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
)

// Follow controller-runtime's healthz.Handler format for registered checks.
// The manager's cache gate is independent of the named checker registry:
// excluding any or all of the latter cannot make a stale cache ready.
func serveCompatProbe(w http.ResponseWriter, r *http.Request, checks []namedCheck, status ProbeStatus, ready bool, name string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if name != "" {
		if len(checks) == 0 && name == "ping" {
			fmt.Fprint(w, "ok")
			return
		}
		for _, c := range checks {
			if name == c.name {
				if !c.check(status) {
					http.Error(w, "internal server error: check failed", http.StatusInternalServerError)
					return
				}
				fmt.Fprint(w, "ok")
				return
			}
		}
		http.NotFound(w, r)
		return
	}

	// The aggregate and http.Error paths set nosniff. A successful named
	// check is the constant "ok" served by the upstream CheckHandler.
	w.Header().Set("X-Content-Type-Options", "nosniff")
	query := r.URL.Query()
	excluded := make(map[string]bool)
	for _, value := range query["exclude"] {
		// Unknown exclusions appear in public reports. Bound the text and
		// never reflect binary data or control characters into a response.
		if len(value) <= 253 && strings.IndexFunc(value, func(r rune) bool { return r < ' ' || r > '~' }) < 0 {
			excluded[value] = true
		}
	}

	var out strings.Builder
	failed := ready && !status.CachesSynced
	if failed {
		out.WriteString("[-]cache-sync failed: reason withheld\n")
	}
	if len(checks) == 0 {
		out.WriteString("[+]ping ok\n")
	}
	ordered := slices.Clone(checks)
	slices.SortFunc(ordered, func(a, b namedCheck) int { return strings.Compare(a.name, b.name) })
	for _, c := range ordered {
		switch {
		case excluded[c.name]:
			delete(excluded, c.name)
			fmt.Fprintf(&out, "[+]%s excluded: ok\n", c.name)
		case c.check(status):
			fmt.Fprintf(&out, "[+]%s ok\n", c.name)
		default:
			failed = true
			fmt.Fprintf(&out, "[-]%s failed: reason withheld\n", c.name)
		}
	}
	if !failed && !query.Has("verbose") {
		fmt.Fprint(w, "ok")
		return
	}
	if len(excluded) != 0 {
		unknown := make([]string, 0, len(excluded))
		for key := range excluded {
			unknown = append(unknown, key)
		}
		slices.Sort(unknown)
		out.WriteString("warn: some health checks cannot be excluded: no matches for ")
		for i, key := range unknown {
			if i != 0 {
				out.WriteByte(',')
			}
			fmt.Fprintf(&out, "%q", key)
		}
		out.WriteByte('\n')
	}
	if failed {
		w.WriteHeader(http.StatusInternalServerError)
		out.WriteString("healthz check failed\n")
	} else {
		out.WriteString("healthz check passed\n")
	}
	fmt.Fprint(w, out.String())
}
