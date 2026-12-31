package main

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

// CacheSyncPolicy opts existing static caches into local periodic updates.
// Nil Period uses controller-runtime's ten hours. Zero disables a scope.
// Positive periods are jittered once per GVK and namespace per manager run,
// then floored at one second. Explicit registration timers remain exact.
// Rules never change which resources are watched or how feeds are shared.
type CacheSyncPolicy struct {
	Period     *time.Duration
	Namespaces map[string]time.Duration    // "*" covers remaining namespaced objects
	ByKind     map[Resource]KindSyncPolicy // key excludes namespace
}

// A nil Namespaces map inherits the manager's namespace entries wholesale,
// including explicit zeroes, before applying the kind default. A non-nil
// map replaces those entries (an empty map bypasses them entirely). A nil
// value in that replacement inherits kind, matching manager namespace,
// then global period, in that order. Cluster kinds have no namespace map.
type KindSyncPolicy struct {
	Period     *time.Duration
	Namespaces map[string]*time.Duration
}

const (
	maxSyncKinds      = 64
	maxSyncNamespaces = 32
)

func validSyncNamespace(ns string) bool {
	return ns == "*" || len(validation.IsDNS1123Label(ns)) == 0
}

func validSyncPeriod(period *time.Duration) bool {
	return period == nil || *period >= 0 && *period <= 24*time.Hour && *period%time.Millisecond == 0
}

func (m Manager) validateSyncPolicy(p *CacheSyncPolicy) error {
	if !m.Options.Watch || !m.Options.Cache {
		return fmt.Errorf("cache sync periods require --watch and --cache")
	}
	if !validSyncPeriod(p.Period) || len(p.ByKind) > maxSyncKinds || len(p.Namespaces) > maxSyncNamespaces {
		return fmt.Errorf("invalid cache sync policy")
	}
	for ns, period := range p.Namespaces {
		if !validSyncNamespace(ns) || !validSyncPeriod(&period) {
			return fmt.Errorf("invalid namespace cache sync period")
		}
	}
	for key, rule := range p.ByKind {
		if key.Namespace != "" || key.validate() != nil || !validSyncPeriod(rule.Period) || len(rule.Namespaces) > maxSyncNamespaces {
			return fmt.Errorf("invalid kind cache sync policy")
		}
		found := false
		for i := range m.controllers {
			if target, ok := m.controllers[i].staticResource(key); ok {
				if target.Namespace == "" && rule.Namespaces != nil {
					return fmt.Errorf("cluster-scoped kind cannot have namespace cache sync periods")
				}
				found = true
			}
		}
		if !found {
			return fmt.Errorf("cache sync period requires a registered static kind")
		}
		for ns, period := range rule.Namespaces {
			if !validSyncNamespace(ns) || !validSyncPeriod(period) {
				return fmt.Errorf("invalid kind namespace cache sync period")
			}
		}
	}
	return nil
}

// Resolve only at setup. A concrete policy entry is excluded from the
// wildcard clock even when disabled or when no object exists there yet.
func (p *CacheSyncPolicy) periodFor(target Resource) time.Duration {
	rule := p.ByKind[target.kindKey()]
	ns := target.Namespace
	if ns != "" {
		if rule.Namespaces == nil {
			if d, ok := p.Namespaces[ns]; ok {
				return d
			}
			if d, ok := p.Namespaces["*"]; ok {
				return d
			}
		} else {
			d, ok := rule.Namespaces[ns]
			if !ok {
				ns = "*"
				d, ok = rule.Namespaces[ns]
			}
			if ok {
				if d != nil {
					return *d
				}
				if inherited, exists := p.Namespaces[ns]; rule.Period == nil && exists {
					return inherited
				}
			}
		}
	}
	if rule.Period != nil {
		return *rule.Period
	}
	if p.Period != nil {
		return *p.Period
	}
	return 10 * time.Hour
}

func (p *CacheSyncPolicy) scopes(target Resource) []string {
	if target.Namespace != "*" {
		return strings.Split(target.Namespace, "+")
	}
	names := []string{"*"}
	if rows := p.ByKind[target.kindKey()].Namespaces; rows != nil {
		for ns := range rows {
			if ns != "*" {
				names = append(names, ns)
			}
		}
	} else {
		for ns := range p.Namespaces {
			if ns != "*" {
				names = append(names, ns)
			}
		}
	}
	return names
}

// A run owns the sampled periods. Dispatchers share these immutable values
// but start independent deadlines only once activated and synced.
type cachePeriods map[Resource]map[string]time.Duration

func (m Manager) resolveCachePeriods(draw func(int64) int64) (cachePeriods, error) {
	p := m.CacheSync
	if p == nil {
		return nil, nil
	}
	if err := m.validateSyncPolicy(p); err != nil {
		return nil, err
	}
	if draw == nil {
		draw = rand.Int64N
	}
	sampled := make(map[Resource]time.Duration)
	periods := make(cachePeriods)
	for _, entry := range m.controllers {
		for _, target := range entry.staticResources() {
			if _, done := periods[target]; done {
				continue
			}
			rows := make(map[string]time.Duration)
			active := false
			for _, ns := range p.scopes(target) {
				scope := target
				scope.Namespace = ns
				d, found := sampled[scope]
				if !found {
					d = p.periodFor(scope)
					if d != 0 {
						// Uniform [0.9, 1.1) before client-go's minimum.
						d = max(time.Second, d-d/10+time.Duration(draw(int64(d/5))))
					}
					sampled[scope] = d
				}
				rows[ns] = d
				active = active || d != 0
			}
			if !active {
				rows = nil
			}
			periods[target] = rows
		}
	}
	return periods, nil
}

// Conformance host only. The final field is a non-negative period in
// milliseconds, or "inherit" for a row in an explicit kind namespace map.
func (m *Manager) cachePeriodFlag(spec string) error {
	parts := strings.SplitN(spec, ",", 5)
	if len(parts) > 4 {
		return fmt.Errorf("expected --cache-sync-period-ms=[VERSION,KIND,][NAMESPACE,]MS")
	}
	raw := parts[len(parts)-1]
	var period *time.Duration
	if len(parts) != 4 || raw != "inherit" {
		n, err := strconv.ParseUint(raw, 10, 32)
		if err != nil || n > 86_400_000 {
			return fmt.Errorf("expected cache sync period from 0 to 86400000 ms")
		}
		d := time.Duration(n) * time.Millisecond
		period = &d
	}
	if m.CacheSync == nil {
		m.CacheSync = &CacheSyncPolicy{}
	}
	p := m.CacheSync
	switch len(parts) {
	case 1:
		if p.Period != nil {
			return fmt.Errorf("duplicate default cache sync period")
		}
		p.Period = period
	case 2:
		ns := parts[0]
		if _, exists := p.Namespaces[ns]; exists || !validSyncNamespace(ns) || len(p.Namespaces) >= maxSyncNamespaces {
			return fmt.Errorf("invalid, duplicate or excess namespace cache sync period")
		}
		if p.Namespaces == nil {
			p.Namespaces = make(map[string]time.Duration)
		}
		p.Namespaces[ns] = *period
	default:
		key := Resource{Version: parts[0], Kind: parts[1]}
		rule, exists := p.ByKind[key]
		if key.validate() != nil || !exists && len(p.ByKind) >= maxSyncKinds {
			return fmt.Errorf("invalid or excess cache sync kind")
		}
		if len(parts) == 3 {
			if rule.Period != nil {
				return fmt.Errorf("duplicate kind cache sync period")
			}
			rule.Period = period
		} else {
			ns := parts[2]
			if _, exists := rule.Namespaces[ns]; exists || !validSyncNamespace(ns) || len(rule.Namespaces) >= maxSyncNamespaces {
				return fmt.Errorf("invalid, duplicate or excess kind namespace cache sync period")
			}
			if rule.Namespaces == nil {
				rule.Namespaces = make(map[string]*time.Duration)
			}
			rule.Namespaces[ns] = period
		}
		if p.ByKind == nil {
			p.ByKind = make(map[Resource]KindSyncPolicy)
		}
		p.ByKind[key] = rule
	}
	return nil
}
