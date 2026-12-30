package main

import (
	"fmt"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
)

const serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"

// Only an explicit in-cluster endpoint opts into pod credentials. Derive
// the same HTTPS arguments that the individual commands already validate.
func clusterArgs(args []string) ([]string, error) {
	if len(args) < 2 || args[1] != "in-cluster" {
		return args, nil
	}
	switch args[0] {
	case "client", "manager", "reconcile", "operator", "rollout", "requests", "assignments":
	default:
		return args, nil
	}
	host, ok := serviceHost(os.Getenv("KUBERNETES_SERVICE_HOST"))
	if !ok {
		return nil, fmt.Errorf("invalid or missing KUBERNETES_SERVICE_HOST")
	}
	port, err := strconv.ParseUint(os.Getenv("KUBERNETES_SERVICE_PORT"), 10, 16)
	if err != nil || port == 0 {
		return nil, fmt.Errorf("invalid or missing KUBERNETES_SERVICE_PORT")
	}
	out := []string{args[0], "https://" + net.JoinHostPort(host, strconv.FormatUint(port, 10))}
	dir := ""
	for _, arg := range args[2:] {
		key, value, _ := strings.Cut(arg, "=")
		switch key {
		case "--ca-file", "--token-file", "--client-cert-file", "--client-key-file", "--reload-client-certificate", "--client-certificate-refresh-ms":
			return nil, fmt.Errorf("%s conflicts with in-cluster credentials", key)
		case "--service-account-dir":
			if dir != "" || value == "" || strings.ContainsAny(value, "\x00\r\n") {
				return nil, fmt.Errorf("expected a single nonempty --service-account-dir=DIR")
			}
			dir = value
		default:
			out = append(out, arg)
		}
	}
	if dir == "" {
		dir = serviceAccountDir
	}
	dir = strings.TrimRight(dir, "/")
	return append(out, "--ca-file="+dir+"/ca.crt", "--token-file="+dir+"/token"), nil
}

func serviceHost(host string) (string, bool) {
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
		if !strings.Contains(host, ":") {
			return "", false
		}
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return host, ip.Zone() == ""
	}
	// Require ASCII DNS labels. A numeric final label is reserved for
	// dotted-decimal IPv4, which must already have parsed above.
	if len(host) > 253 || strings.IndexFunc(host, func(r rune) bool { return r > 127 }) >= 0 {
		return "", false
	}
	labels := strings.Split(strings.ToLower(host), ".")
	// Some system resolvers also accept shortened or hexadecimal IPv4
	// spellings as addresses. Keep those out of the DNS branch.
	numericAddress := len(labels) <= 4
	for _, label := range labels {
		if len(validation.IsDNS1123Label(label)) != 0 {
			return "", false
		}
		if hex, ok := strings.CutPrefix(label, "0x"); ok {
			numericAddress = numericAddress && strings.Trim(hex, "0123456789abcdef") == ""
		} else {
			numericAddress = numericAddress && strings.Trim(label, "0123456789") == ""
		}
	}
	return host, !numericAddress && strings.Trim(labels[len(labels)-1], "0123456789") != ""
}
