package main

import (
	"bytes"
	"encoding/base64"
	"errors"
	"io"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"
)

// Kubeconfig selects an explicit Path or an ordered list of Paths. It never
// consults environment variables or changes an operation's namespace.
type Kubeconfig struct {
	Path, Context string
	Paths         []string
	// ServerOptions permits a canonical HTTPS path and tls-server-name
	// in the selected trusted cluster record.
	ServerOptions bool
	// Impersonation requires an explicit "as" on the selected user, in
	// addition to its own bearer token or mutual TLS credentials.
	Impersonation bool
	// Proxy requires an explicit HTTP(S) CONNECT or SOCKS5 proxy-url on the selected
	// cluster. No ambient proxy settings or credentials are consulted.
	Proxy bool
	// ProxyAuth additionally requires username and password in proxy-url.
	// They travel in plaintext unless the proxy uses HTTPS.
	ProxyAuth bool
	// ProxyCAFile selects HTTPS CONNECT with independent trust roots.
	// ProxyServerName optionally overrides the proxy host for verification.
	ProxyCAFile, ProxyServerName string
}

type connectionConfig struct {
	identity                                 *clientIdentity
	subject                                  *kubeSubject
	http2                                    bool
	endpoint, caFile, tokenFile              string
	basePath, serverName, proxy              string
	proxyBasic, proxyCAFile, proxyServerName string
	caData                                   []byte
	token                                    string
}

var errKubeconfig = errors.New("invalid or unsupported kubeconfig")

func connectionFor(endpoint, caFile, tokenFile string, selector Kubeconfig) (connectionConfig, error) {
	if endpoint != "kubeconfig" {
		if selector.Path != "" || len(selector.Paths) != 0 || selector.Context != "" || selector.ServerOptions || selector.Impersonation || selector.Proxy || selector.ProxyAuth || selector.ProxyCAFile != "" || selector.ProxyServerName != "" {
			return connectionConfig{}, errors.New("kubeconfig options require the kubeconfig endpoint")
		}
		return connectionConfig{endpoint: endpoint, caFile: caFile, tokenFile: tokenFile}, nil
	}
	if (selector.Path == "") == (len(selector.Paths) == 0) || len(selector.Paths) > 16 || caFile != "" || tokenFile != "" {
		return connectionConfig{}, errors.New("kubeconfig requires exactly one of --kubeconfig or --kubeconfig-list without --ca-file or --token-file")
	}
	paths := selector.Paths
	if selector.Path != "" {
		paths = []string{selector.Path}
	}
	for _, path := range paths {
		if path == "" || strings.ContainsAny(path, "\x00\r\n") {
			return connectionConfig{}, errKubeconfig
		}
	}
	var merged kubeSources
	for _, path := range paths {
		raw, err := credentialFile(path, 4<<20)
		if err != nil {
			return connectionConfig{}, errors.New("cannot read kubeconfig")
		}
		if err := merged.add(path, raw); err != nil {
			return connectionConfig{}, err
		}
	}
	return merged.selectContext(selector)
}

// Validate the node tree before selection. No resolution, alias expansion,
// environment substitution or credential plugins run when reading the file.
func checkKubeNode(node *yaml.Node, depth int, count *int) bool {
	*count++
	if depth > 64 || *count > 65536 || node.Kind == yaml.AliasNode || node.Anchor != "" || node.Style&yaml.TaggedStyle != 0 {
		return false
	}
	if node.Kind == yaml.MappingNode {
		keys := make(map[string]bool)
		for i := 0; i < len(node.Content); i += 2 {
			key := node.Content[i]
			if key.Kind != yaml.ScalarNode || key.Tag != "!!str" || key.Value == "<<" || keys[key.Value] {
				return false
			}
			keys[key.Value] = true
		}
	}
	for _, child := range node.Content {
		if !checkKubeNode(child, depth+1, count) {
			return false
		}
	}
	return true
}

type kubeFields map[string]*yaml.Node

func kubeMap(node *yaml.Node) kubeFields {
	if node == nil || node.Kind != yaml.MappingNode {
		return nil
	}
	fields := make(kubeFields, len(node.Content)/2)
	for i := 0; i < len(node.Content); i += 2 {
		fields[node.Content[i].Value] = node.Content[i+1]
	}
	return fields
}

func (m kubeFields) text(key string) string {
	n := m[key]
	if n == nil || n.Kind != yaml.ScalarNode || n.Tag != "!!str" || strings.ContainsAny(n.Value, "\x00\r\n") {
		return ""
	}
	return n.Value
}

// Keep entire records, including the origin of file-relative credentials.
// Selecting an incomplete high-priority record must fail rather than mixing
// its settings with credentials from another file.
type kubeEntry struct {
	path string
	kubeFields
}

type kubeSources struct {
	current                   string
	contexts, clusters, users map[string]kubeEntry
}

func mergeKubeEntries(dst map[string]kubeEntry, entries *yaml.Node, field, path string) error {
	if entries == nil || entries.Tag == "!!null" {
		return nil
	}
	if entries.Kind != yaml.SequenceNode {
		return errKubeconfig
	}
	names := make(map[string]bool)
	for _, entry := range entries.Content {
		item := kubeMap(entry)
		key := item.text("name")
		record := kubeMap(item[field])
		if key == "" || names[key] || record == nil {
			return errKubeconfig
		}
		names[key] = true
		if _, exists := dst[key]; !exists {
			dst[key] = kubeEntry{path: path, kubeFields: record}
		}
	}
	return nil
}

func (k kubeEntry) relative(path string) string {
	if path == "" || filepath.IsAbs(path) {
		return path
	}
	return filepath.Join(filepath.Dir(k.path), path)
}

func kubeServer(endpoint string) bool {
	u, err := url.Parse(endpoint)
	if err != nil || !strings.HasPrefix(endpoint, "https://") || u.User != nil || u.Host == "" ||
		u.Path != "" || strings.ContainsAny(endpoint, "?#%") || strings.HasSuffix(endpoint, ":") {
		return false
	}
	host := u.Host
	if p := u.Port(); p != "" {
		if n, err := strconv.ParseUint(p, 10, 16); err != nil || n == 0 {
			return false
		}
		host = strings.TrimSuffix(host, ":"+p)
	}
	if strings.Contains(host, ":") && !strings.HasPrefix(host, "[") {
		return false
	}
	_, valid := serviceHost(host)
	return valid
}

// Never clean or unescape a proxy path. The exact configured segments are
// part of the authenticated endpoint and must reach the server unchanged.
func kubeEndpoint(server string, options bool) (connectionConfig, error) {
	raw, ok := strings.CutPrefix(server, "https://")
	authority, path, _ := strings.Cut(raw, "/")
	config := connectionConfig{endpoint: "https://" + authority}
	if !ok || !kubeServer(config.endpoint) {
		return connectionConfig{}, errKubeconfig
	}
	if path != "" {
		if !options {
			return connectionConfig{}, errKubeconfig
		}
		for segment := range strings.SplitSeq(path, "/") {
			if segment == "" || segment == "." || segment == ".." {
				return connectionConfig{}, errKubeconfig
			}
			for _, r := range segment {
				if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("-._~", r)) {
					return connectionConfig{}, errKubeconfig
				}
			}
		}
		config.basePath = "/" + path
	}
	return config, nil
}

func (k Kubeconfig) parse(raw []byte) (connectionConfig, error) {
	var merged kubeSources
	if err := merged.add(k.Path, raw); err != nil {
		return connectionConfig{}, err
	}
	return merged.selectContext(k)
}

func (m *kubeSources) add(path string, raw []byte) error {
	var doc, extra yaml.Node
	var count int
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	if !utf8.Valid(raw) || dec.Decode(&doc) != nil || len(doc.Content) != 1 || dec.Decode(&extra) != io.EOF ||
		!checkKubeNode(doc.Content[0], 0, &count) {
		return errKubeconfig
	}
	root := kubeMap(doc.Content[0])
	if root.text("kind") != "Config" || root.text("apiVersion") != "v1" {
		return errKubeconfig
	}
	if current := root["current-context"]; current != nil {
		if current.Kind != yaml.ScalarNode || current.Tag != "!!str" || strings.ContainsAny(current.Value, "\x00\r\n") {
			return errKubeconfig
		}
		if m.current == "" {
			m.current = current.Value
		}
	}
	if m.contexts == nil {
		m.contexts, m.clusters, m.users = make(map[string]kubeEntry), make(map[string]kubeEntry), make(map[string]kubeEntry)
	}
	if err := mergeKubeEntries(m.contexts, root["contexts"], "context", path); err != nil {
		return err
	}
	if err := mergeKubeEntries(m.clusters, root["clusters"], "cluster", path); err != nil {
		return err
	}
	return mergeKubeEntries(m.users, root["users"], "user", path)
}

func (m *kubeSources) selectContext(k Kubeconfig) (connectionConfig, error) {
	name := k.Context
	if name == "" {
		name = m.current
	}
	context := m.contexts[name]
	cluster := m.clusters[context.text("cluster")]
	user := m.users[context.text("user")]
	config, err := kubeEndpoint(cluster.text("server"), k.ServerOptions)
	if err != nil || len(user.kubeFields) < 1 {
		return connectionConfig{}, errKubeconfig
	}
	if (k.ProxyAuth || k.ProxyCAFile != "") && !k.Proxy || k.Proxy != (cluster.kubeFields["proxy-url"] != nil) ||
		strings.ContainsAny(k.ProxyCAFile, "\x00\r\n") {
		return connectionConfig{}, errKubeconfig
	}
	if k.ProxyServerName != "" {
		if _, ok := serviceHost(k.ProxyServerName); k.ProxyCAFile == "" || !ok || strings.ContainsAny(k.ProxyServerName, "[]") {
			return connectionConfig{}, errKubeconfig
		}
		config.proxyServerName = strings.ToLower(k.ProxyServerName)
	}
	if (k.ProxyCAFile != "") != strings.HasPrefix(cluster.text("proxy-url"), "https://") {
		return connectionConfig{}, errKubeconfig
	}
	for key, field := range cluster.kubeFields {
		switch key {
		case "server", "certificate-authority", "certificate-authority-data":
		case "proxy-url":
			config.proxyCAFile = k.ProxyCAFile
			config.proxy, config.proxyBasic, err = selectedProxy(cluster.text(key), k.ProxyAuth)
			if err != nil {
				return connectionConfig{}, errKubeconfig
			}
		case "tls-server-name":
			value := cluster.text(key)
			if _, ok := serviceHost(value); !k.ServerOptions || !ok || strings.ContainsAny(value, "[]") {
				return connectionConfig{}, errKubeconfig
			}
			config.serverName = strings.ToLower(value)
		case "insecure-skip-tls-verify":
			if field.Tag != "!!bool" || !strings.EqualFold(field.Value, "false") {
				return connectionConfig{}, errKubeconfig
			}
		default:
			return connectionConfig{}, errKubeconfig
		}
	}
	if k.Impersonation {
		user, config.subject, err = splitKubeSubject(user)
		if err != nil {
			return connectionConfig{}, errKubeconfig
		}
	}
	if len(user.kubeFields) != 1 {
		if err := config.kubeIdentity(user); err != nil {
			return connectionConfig{}, errKubeconfig
		}
	} else if token := user.text("token"); token != "" {
		if len(token) > 64*1024 || !validBearerToken(token) {
			return connectionConfig{}, errKubeconfig
		}
		config.token = token
	} else if path := user.text("tokenFile"); path != "" {
		config.tokenFile = user.relative(path)
	} else {
		return connectionConfig{}, errKubeconfig
	}
	ca, embedded := cluster.kubeFields["certificate-authority"], cluster.kubeFields["certificate-authority-data"]
	if (ca == nil) == (embedded == nil) {
		return connectionConfig{}, errKubeconfig
	}
	if ca != nil {
		config.caFile = cluster.relative(cluster.text("certificate-authority"))
		if config.caFile == "" {
			return connectionConfig{}, errKubeconfig
		}
	} else {
		if embedded.Tag != "!!str" {
			return connectionConfig{}, errKubeconfig
		}
		data, err := base64.StdEncoding.Strict().DecodeString(embedded.Value)
		if err != nil || len(data) == 0 {
			return connectionConfig{}, errKubeconfig
		}
		config.caData = data
	}
	return config, nil
}
