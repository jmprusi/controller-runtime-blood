package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"
)

func wantsManagerLogs(args []string) bool {
	if len(args) < 2 {
		return false
	}
	switch args[0] {
	case "webhook":
		return slices.Contains(args[1:], "--log-admission")
	case "manager":
		if slices.Contains(args[1:], "--log-api-warnings") {
			return true
		}
		fallthrough
	case "operator", "assignments":
		return slices.Contains(args[1:], "--log-reconciles") || slices.Contains(args[1:], "--log-watch-errors") || slices.Contains(args[1:], "--log-admission")
	}
	return false
}

type logSamplesKey struct{}

type managerLogOptions struct {
	admissionConstructor                         AdmissionLogConstructor
	constructors                                 map[string]string
	reconciles, watches, admissions, apiWarnings bool
	fields                                       map[string]string
}

func logOptions(args []string) ([]string, managerLogOptions, error) {
	flags := make([]string, 0, len(args))
	fields := make(map[string]string)
	opts := managerLogOptions{fields: fields, constructors: make(map[string]string)}
	for _, arg := range args {
		if arg == "--log-reconciles" && !opts.reconciles {
			opts.reconciles = true
			continue
		}
		if arg == "--log-api-warnings" && args[0] == "manager" && !opts.apiWarnings {
			opts.apiWarnings = true
			continue
		}
		if arg == "--log-watch-errors" && !opts.watches {
			opts.watches = true
			continue
		}
		if arg == "--log-admission" && !opts.admissions {
			opts.admissions = true
			continue
		}
		if mode, ok := strings.CutPrefix(arg, "--admission-log-constructor="); ok {
			if opts.admissionConstructor != nil || mode != "operation" && mode != "off" {
				return nil, managerLogOptions{}, fmt.Errorf("invalid admission log constructor")
			}
			opts.admissionConstructor = func(info AdmissionLogInfo) AdmissionLogPlan {
				if mode == "off" {
					return AdmissionLogPlan{Disabled: true}
				}
				return AdmissionLogPlan{Fields: map[string]string{"operation": info.Operation, "kind": info.Kind}}
			}
			continue
		}
		if item, ok := strings.CutPrefix(arg, "--log-constructor="); ok {
			name, mode, found := strings.Cut(item, ",")
			shard := args[0] == "assignments" && name == "assignments/typed" && mode == "shard"
			if !found || name == "" || (mode != "off" && mode != "resource" && !shard) || opts.constructors[name] != "" {
				return nil, managerLogOptions{}, fmt.Errorf("invalid log constructor")
			}
			opts.constructors[name] = mode
			continue
		}
		if item, ok := strings.CutPrefix(arg, "--log-field="); ok {
			key, value, found := strings.Cut(item, "=")
			if _, dup := fields[key]; dup || !found || len(fields) == 16 {
				return nil, managerLogOptions{}, fmt.Errorf("invalid log field")
			}
			fields[key] = value
			continue
		}
		if strings.HasPrefix(arg, "--log-api-warnings") || strings.HasPrefix(arg, "--log-reconciles") || strings.HasPrefix(arg, "--log-watch-errors") || strings.HasPrefix(arg, "--log-admission") {
			return nil, managerLogOptions{}, fmt.Errorf("invalid log flag")
		}
		flags = append(flags, arg)
	}
	if (opts.admissionConstructor != nil && !opts.admissions) ||
		(!opts.reconciles && (!opts.watches && !opts.admissions && !opts.apiWarnings || len(fields) != 0 || len(opts.constructors) != 0)) || logTags(fields, nil) == nil ||
		(opts.admissions && (len(flags) == 0 || flags[0] == "assignments" || flags[0] == "webhook" && (opts.reconciles || opts.watches))) {
		return nil, managerLogOptions{}, fmt.Errorf("invalid reconcile log flags")
	}
	if opts.constructors["assignments/typed"] == "shard" && logTags(fields, assignmentLogPlan(assignmentKey{}).Fields) == nil {
		return nil, managerLogOptions{}, fmt.Errorf("invalid shard log fields")
	}
	return flags, opts, nil
}

// Only the CLI owns stderr. A busy collector drops records after 256
// pending lines. A blocked stderr cannot extend shutdown by more than 250ms.
func runLogged(args []string) bool {
	signal.Ignore(syscall.SIGPIPE)
	flags, opts, err := logOptions(args)
	// One ordered queue and one stderr writer for all structured streams.
	records := make(chan any, 256)
	ctx := context.Background()
	if opts.reconciles {
		if opts.constructors["assignments/typed"] == "shard" {
			delete(opts.constructors, "assignments/typed")
			ctx = context.WithValue(ctx, assignmentShardLogs{}, true)
		}
		ctx = context.WithValue(ctx, logSamplesKey{}, opts.constructors)
		ctx = context.WithValue(ctx, cliLoggerKey{}, &reconcileLogger{cli: records, fields: opts.fields})
	}
	if opts.apiWarnings {
		ctx = context.WithValue(ctx, apiWarningCLIKey{}, (chan<- any)(records))
	}
	if opts.watches {
		ctx = context.WithValue(ctx, watchErrorsKey{}, watchErrorSink{cli: records})
	}
	if opts.admissions {
		ctx = context.WithValue(ctx, admissionLogsKey{}, (chan<- any)(records))
		if opts.admissionConstructor != nil {
			ctx = context.WithValue(ctx, admissionConstructorKey{}, opts.admissionConstructor)
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		writer := json.NewEncoder(os.Stderr)
		for record := range records {
			if writer.Encode(record) != nil {
				return
			}
		}
	}()
	if err == nil {
		err = run(ctx, flags)
	}
	if err != nil {
		offerLog[any](records, map[string]string{"event": "failure"})
	}
	close(records)
	select {
	case <-done:
	case <-time.After(250 * time.Millisecond):
	}
	return err == nil
}
