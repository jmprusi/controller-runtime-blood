package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

func parseOperation(args []string) (operation, error) {
	var op operation
	if len(args) < 2 {
		return op, fmt.Errorf("expected a verb and API version")
	}
	op.verb, op.version = args[0], args[1]
	flags := args[2:]
	if op.verb != "openapi" {
		if len(flags) == 0 {
			return op, fmt.Errorf("expected a kind")
		}
		op.kind, flags = flags[0], flags[1:]
	}
	switch op.verb {
	case "openapi":
		if err := validateAPIVersion(op.version); err != nil {
			return op, err
		}
	case "logs":
		if op.version != "v1" || op.kind != "Pod" {
			return op, fmt.Errorf("logs requires a v1 Pod")
		}
		op.logs = &PodLogOptions{}
	case "resolve":
		op.group, op.version = op.version, ""
		if op.group == "" {
			return op, fmt.Errorf("use - for the core API group")
		}
		if op.group == "-" {
			op.group = ""
		}
	case "set-owner", "remove-owner":
		op.owner = &ownerCommand{remove: op.verb == "remove-owner"}
		fallthrough
	case "get", "create", "create-or-patch", "create-or-update", "list", "watch", "patch", "apply", "update", "delete", "delete-collection":
		if err := validateKind(op); err != nil {
			return op, err
		}
	default:
		return op, fmt.Errorf("unknown verb %q", op.verb)
	}
	collection := op.verb == "list" || op.verb == "watch"
	seen := map[string]bool{}
	for _, arg := range flags {
		flag, value, hasValue := strings.Cut(arg, "=")
		boolean := arg == "--intercept-request" || arg == "--intercept-response" || arg == "--with-status" || arg == "--reload-client-certificate" || arg == "--http2" || flag == "--kubeconfig-impersonation" || flag == "--kubeconfig-server-options" || flag == "--kubeconfig-proxy" || flag == "--kubeconfig-proxy-auth" || flag == "--status-json" || flag == "--force" || flag == "--dry-run" || flag == "--all-pages" || flag == "--metadata-only" ||
			flag == "--allow-watch-bookmarks" || flag == "--send-initial-events" || arg == "--controller" ||
			(op.logs != nil && (arg == "--timestamps" || arg == "--previous" || arg == "--follow"))
		if seen[flag] || (!boolean && (!hasValue || value == "")) {
			return op, fmt.Errorf("duplicate or empty flag %q", flag)
		}
		seen[flag] = true
		switch {
		case arg == "--intercept-request":
			op.interceptRequest = true
		case arg == "--intercept-response":
			op.interceptResponse = true
		case arg == "--intercept-stream=redact":
			op.redactStream = true
		case flag == "--api-max-retries" || flag == "--api-watch-retries":
			if err := apiRetriesFlag(&op.apiMaxRetries, &op.apiWatchRetries, flag, value); err != nil {
				return op, err
			}
		case flag == "--api-qps" || flag == "--api-burst":
			if err := apiRateFlag(&op.apiQPS, &op.apiBurst, flag, value); err != nil {
				return op, err
			}
		case flag == "--client-certificate-refresh-ms":
			elapsed, err := parseCertificateRefresh(value)
			if err != nil {
				return op, err
			}
			op.clientCertificateRefresh = elapsed
		case arg == "--reload-client-certificate":
			op.reloadClientCertificate = true
		case arg == "--http2":
			op.http2 = true
		case arg == "--status-json":
			op.statusJSON = true
		case flag == "--kubeconfig-proxy-ca-file":
			op.kubeconfig.ProxyCAFile = value
		case flag == "--kubeconfig-proxy-server-name":
			op.kubeconfig.ProxyServerName = value
		case arg == "--kubeconfig-proxy-auth":
			op.kubeconfig.ProxyAuth = true
		case arg == "--kubeconfig-proxy":
			op.kubeconfig.Proxy = true
		case arg == "--kubeconfig-impersonation":
			op.kubeconfig.Impersonation = true
		case arg == "--kubeconfig-server-options":
			op.kubeconfig.ServerOptions = true
		case flag == "--client-cert-file":
			op.identityFiles.cert = value
		case flag == "--client-key-file":
			op.identityFiles.key = value
		case flag == "--ca-file":
			op.caFile = value
		case flag == "--token-file":
			op.tokenFile = value
		case flag == "--kubeconfig":
			op.kubeconfig.Path = value
		case flag == "--kubeconfig-list":
			op.kubeconfig.Paths = strings.SplitN(value, ":", 17)
		case flag == "--context":
			op.kubeconfig.Context = value
		case op.verb == "resolve" && flag == "--api-version":
			op.version = value
		case op.verb == "resolve" || op.verb == "openapi":
			return op, fmt.Errorf("invalid %s flag %q", op.verb, flag)
		case flag == "--namespace" && len(validation.IsDNS1123Label(value)) == 0:
			op.namespace = value
		case flag == "--name" && validObjectName(value):
			op.name = value
		case op.logs != nil:
			if err := op.logs.option(arg, flag, value); err != nil {
				return op, err
			}
		case op.owner != nil:
			if err := op.owner.option(arg, flag, value); err != nil {
				return op, err
			}
		case op.verb == "create-or-patch" && arg == "--with-status":
			op.withStatus = true
		case op.verb == "create-or-patch" || op.verb == "create-or-update":
			return op, fmt.Errorf("invalid %s flag %q", op.verb, flag)
		case flag == "--subresource":
			op.subresource = value
		case flag == "--label-selector" && (collection || op.verb == "delete-collection"):
			op.labelSelector = value
		case flag == "--field-selector" && (collection || op.verb == "delete-collection"):
			op.fieldSelector = value
		case flag == "--resource-version" && collection:
			op.resourceVersion = value
		case flag == "--resource-version-match" && collection:
			op.resourceVersionMatch = metav1.ResourceVersionMatch(value)
		case flag == "--timeout-seconds" && collection:
			n, err := strconv.ParseUint(value, 10, 31)
			if err != nil || n == 0 {
				return op, fmt.Errorf("invalid timeout seconds")
			}
			op.timeoutSeconds = int64(n)
		case arg == "--allow-watch-bookmarks" && op.verb == "watch":
			op.allowWatchBookmarks = true
		case arg == "--send-initial-events" && op.verb == "watch":
			op.sendInitialEvents = true
		case arg == "--metadata-only":
			op.metadataOnly = true
		case arg == "--all-pages" && op.verb == "list":
			op.allPages = true
		case flag == "--list-kind" && op.verb == "list":
			op.listKind = value
		case flag == "--limit" && op.verb == "list":
			n, err := strconv.ParseUint(value, 10, 63)
			if err != nil || n == 0 {
				return op, fmt.Errorf("invalid limit")
			}
			op.limit = strconv.FormatUint(n, 10)
		case flag == "--continue" && op.verb == "list":
			op.continuation = value
		case flag == "--patch-type":
			op.patchType = value
		case flag == "--field-validation":
			op.fieldValidation = value
		case arg == "--dry-run":
			op.dryRun = true
		case op.deletes() && (flag == "--precondition-uid" || flag == "--precondition-resource-version" ||
			flag == "--propagation-policy" || flag == "--grace-period-seconds"):
			if err := op.setDeleteOption(flag, value); err != nil {
				return op, err
			}
		case flag == "--field-manager" && op.hasBody():
			op.fieldManager = value
		case arg == "--force" && op.verb == "apply":
			op.force = true
		default:
			return op, fmt.Errorf("invalid %s flag %q", op.verb, flag)
		}
	}
	if op.interceptRequest && !op.hasBody() || op.interceptResponse && !op.hasBody() && op.verb != "get" ||
		op.redactStream && op.verb != "watch" && op.verb != "logs" ||
		op.metadataOnly && (op.interceptRequest || op.interceptResponse || op.redactStream) {
		return op, fmt.Errorf("unexpected interception mode")
	}
	if op.apiQPS == 0 && op.apiBurst != 0 {
		return op, fmt.Errorf("--api-burst requires --api-qps")
	}
	if op.verb == "openapi" {
		return op, nil
	}
	if op.verb == "resolve" {
		return op, validateMapping(op.group, op.kind, op.version)
	}
	if op.logs != nil {
		return op, op.logs.validate(op.namespace, op.name)
	}
	if op.owner != nil {
		return op, validateOwnerPair(op.owner.resource, op.owner.name, Resource{op.version, op.kind, op.namespace}, op.name)
	}
	if err := op.validateCollectionOptions(); err != nil {
		return op, err
	}
	if op.metadataOnly {
		if err := op.validateMetadata(); err != nil {
			return op, err
		}
	}
	if op.listKind != "" && !op.allPages {
		return op, fmt.Errorf("--list-kind requires --all-pages")
	}
	if op.allPages {
		if err := op.validateList(true); err != nil {
			return op, err
		}
	}
	if err := op.validateNameAndSubresource(); err != nil {
		return op, err
	}
	if err := op.validateWriteOptions(); err != nil {
		return op, err
	}
	if op.verb == "apply" && op.fieldManager == "" {
		return op, fmt.Errorf("apply requires --field-manager")
	}
	return op, nil
}

func runClient(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	if len(args) < 3 {
		return fmt.Errorf("usage: reference client ENDPOINT VERB API_VERSION [KIND] [options]")
	}
	op, err := parseOperation(args[1:])
	if err != nil {
		return err
	}
	config, err := op.identityFiles.connection(args[0], op.caFile, op.tokenFile, op.kubeconfig, op.reloadClientCertificate, op.clientCertificateRefresh)
	if err != nil {
		return err
	}
	var body []byte
	if op.interceptResponse || op.hasBody() || op.verb == "create-or-patch" || op.verb == "create-or-update" {
		body, err = readBody(in)
		if err != nil {
			return err
		}
	}
	if op.interceptRequest || op.interceptResponse {
		body, err = op.readTransforms(body)
		if err != nil {
			return err
		}
	}
	config.http2 = op.http2
	c, err := newConfiguredClient(config)
	if err != nil {
		return err
	}
	defer c.http.CloseIdleConnections()
	c.maxRetries, c.watchRetries = op.apiMaxRetries, op.apiWatchRetries
	c.rate, err = newAPIRate(op.apiQPS, op.apiBurst)
	if err != nil {
		return err
	}
	switch op.verb {
	case "openapi":
		var document json.RawMessage
		document, err = (&OperatorClient{api: c}).OpenAPIV3(ctx, op.version)
		if err == nil {
			_, err = out.Write(document)
		}
	case "logs":
		signalCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
		defer stop()
		if op.redactStream {
			out = redactedLogs{out}
		}
		err = (&OperatorClient{api: c}).StreamPodLogs(signalCtx, op.namespace, op.name, *op.logs, out)
		if signalCtx.Err() != nil && ctx.Err() == nil {
			return nil
		}
	case "set-owner", "remove-owner":
		c.discovered = &discoveryCache{}
		var result OwnerChange
		result, err = op.owner.run(ctx, &OperatorClient{api: c}, Resource{op.version, op.kind, op.namespace}, op.name)
		if err == nil {
			return json.NewEncoder(out).Encode(struct {
				Changed bool            `json:"changed"`
				Object  json.RawMessage `json:"object"`
			}{result.Changed, result.Object.Raw})
		}
	case "resolve":
		var mapping RESTMapping
		mapping, err = (&OperatorClient{api: c}).ResolveKind(ctx, op.group, op.kind, op.version)
		if err == nil {
			return json.NewEncoder(out).Encode(mapping)
		}
	case "create-or-patch", "create-or-update":
		c.discovered = &discoveryCache{}
		var result CreateOrPatchResult
		api := &OperatorClient{api: c}
		write := api.CreateOrPatch
		if op.verb == "create-or-update" {
			write = api.CreateOrUpdate
		} else if op.withStatus {
			write = api.CreateOrPatchWithStatus
		}
		result, err = write(ctx, Resource{op.version, op.kind, op.namespace}, op.name, json.RawMessage(body))
		if err == nil {
			return json.NewEncoder(out).Encode(struct {
				Operation PatchOperation  `json:"operation"`
				Object    json.RawMessage `json:"object"`
			}{result.Operation, result.Object.Raw})
		}
	default:
		err = c.execute(ctx, op, body, out)
	}
	if op.redactStream {
		err = redactStreamError(err)
	}
	if op.statusJSON {
		return clientStatusDiagnostic(err)
	}
	return err
}

func validateAPIVersion(apiVersion string) error {
	if apiVersion != "v1" {
		group, version, ok := strings.Cut(apiVersion, "/")
		if !ok || len(validation.IsDNS1123Subdomain(group)) != 0 || len(validation.IsDNS1123Label(version)) != 0 {
			return fmt.Errorf("invalid API version %q", apiVersion)
		}
	}
	return nil
}

func validateKind(op operation) error {
	if err := validateAPIVersion(op.version); err != nil {
		return err
	}
	if len(validation.IsDNS1035Label(strings.ToLower(op.kind))) != 0 {
		return fmt.Errorf("invalid kind %q", op.kind)
	}
	return nil
}
