package main

import (
	"context"
	"errors"
	"strings"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// LogRequest identifies a single controller attempt. Typed targets expose
// only the registration's root GVK and stage name, never application keys.
type LogRequest struct {
	Controller, APIVersion, Kind string
	Namespace, Name              string
}

// ReconcileLogPlan selects the destination and public fields of one attempt.
// An empty destination selects the default sink. An invalid plan drops the
// attempt's records without rerouting them or interrupting reconciliation.
type ReconcileLogPlan struct {
	Disabled    bool
	Destination string
	Fields      map[string]string
}

// LogConstructor runs once per attempt, concurrently across workers. Return
// promptly, with only public labels. No object or manager values are copied.
type LogConstructor func(LogRequest) ReconcileLogPlan

type logBinding struct {
	request LogRequest
	build   LogConstructor
}

// AddLogSink registers an application-owned nonblocking destination. Keep
// its channel open until Run returns. Slow consumers drop records.
func (m *Manager) AddLogSink(name string, sink chan<- ReconcileLog) error {
	if !logIdentifier(name) || sink == nil || m.logSinks[name] != nil || len(m.logSinks) >= 32 {
		return errors.New("invalid or duplicate log destination")
	}
	if m.logSinks == nil {
		m.logSinks = make(map[string]chan<- ReconcileLog)
	}
	m.logSinks[name] = sink
	return nil
}

func (m Manager) logRequest(name string) (LogRequest, bool) {
	root, typed := strings.CutSuffix(name, "/typed")
	for _, c := range m.controllers {
		if c.name == root && (!typed || c.typedWorkers > 0) {
			return LogRequest{Controller: name, APIVersion: c.resource.Version, Kind: c.resource.Kind}, true
		}
	}
	return LogRequest{}, false
}

// SetLogConstructor binds a policy to an existing registration. A typed
// worker is a separate stage named "<registration>/typed".
func (m *Manager) SetLogConstructor(name string, build LogConstructor) error {
	if _, ok := m.logRequest(name); !ok || build == nil || m.logConstructors[name] != nil {
		return errors.New("invalid or duplicate log constructor")
	}
	if m.logConstructors == nil {
		m.logConstructors = make(map[string]LogConstructor)
	}
	m.logConstructors[name] = build
	return nil
}

func resourceLogPlan(r LogRequest) ReconcileLogPlan {
	group := schemeGroup(r.APIVersion)
	if group == "" {
		// The public field grammar does not admit empty strings.
		group = "core"
	}
	return ReconcileLogPlan{Fields: map[string]string{"controllerGroup": group, "controllerKind": r.Kind}}
}

func disabledLogPlan(LogRequest) ReconcileLogPlan { return ReconcileLogPlan{Disabled: true} }

func (m Manager) buildLoggers(ctx context.Context, logger *reconcileLogger) error {
	samples, _ := ctx.Value(logSamplesKey{}).(map[string]string)
	if len(samples)+len(m.logConstructors) == 0 {
		return nil
	}
	logger.bindings = make(map[string]logBinding, len(samples)+len(m.logConstructors))
	for name, build := range m.logConstructors {
		r, ok := m.logRequest(name)
		if !ok || build == nil {
			return errors.New("invalid log constructor")
		}
		logger.bindings[name] = logBinding{r, build}
	}
	for name, mode := range samples {
		r, ok := m.logRequest(name)
		if !ok || logger.bindings[name].build != nil {
			return errors.New("invalid log constructor target")
		}
		switch mode {
		case "off":
			logger.bindings[name] = logBinding{r, disabledLogPlan}
		case "resource":
			if logTags(logger.fields, resourceLogPlan(r).Fields) == nil {
				return errors.New("invalid resource log fields")
			}
			logger.bindings[name] = logBinding{r, resourceLogPlan}
		default:
			return errors.New("invalid log constructor mode")
		}
	}
	return nil
}

func (l *reconcileLogger) forAttempt(controller string, key client.ObjectKey, construct func() ReconcileLogPlan) *reconcileLogger {
	var plan ReconcileLogPlan
	if binding, ok := l.bindings[controller]; ok {
		request := binding.request
		request.Namespace, request.Name = key.Namespace, key.Name
		plan = binding.build(request)
	} else if construct != nil {
		plan = construct()
	} else {
		if l.cli == nil && l.sink == nil {
			return nil
		}
		return l
	}
	if plan.Disabled {
		return nil
	}
	tags := logTags(l.fields, plan.Fields)
	if tags == nil {
		return nil
	}
	next := &reconcileLogger{sink: l.sink, cli: l.cli, fields: tags}
	if plan.Destination != "" {
		next.cli = nil
		next.sink = l.destinations[plan.Destination]
	}
	if next.cli == nil && next.sink == nil {
		return nil
	}
	return next
}
