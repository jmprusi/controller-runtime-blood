package conformance

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	validatePath = "/validate-greetings"
	mutatePath   = "/mutate-greetings"
	convertPath  = "/convert-greetings"
	betaVersion  = "lab.example/v1beta1"
)

type webhook struct {
	address string
	config  *tls.Config
	client  *http.Client
}

func webhookCert(t *testing.T) (*tls.Config, string, string) {
	t.Helper()
	pair, caFlag := clientChain(t, "127.0.0.1")
	ca, err := os.ReadFile(strings.TrimPrefix(caFlag, "--ca-file="))
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		t.Fatalf("load test CA: %v", err)
	}
	write := func(name, typ string, der []byte) string {
		path := filepath.Join(t.TempDir(), name+".pem")
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0600); err != nil {
			t.Fatal(err)
		}
		return "--tls-" + name + "-file=" + path
	}
	key, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	return &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}, write("cert", "CERTIFICATE", pair.Certificate[0]), write("key", "PRIVATE KEY", key)
}

func TestWebhookCLI(t *testing.T) {
	binary := clientBinary(t)
	_, cert, key := webhookCert(t)
	_, _, wrongKey := webhookCert(t)
	held := loopback(t)
	defer held.Close()
	free := loopback(t)
	address := free.Addr().String()
	free.Close()
	for name, args := range map[string][]string{
		"missing-key": {address, cert}, "missing-cert": {address, key},
		"mismatch": {address, cert, wrongKey}, "duplicate": {address, key, cert, key},
		"unknown": {address, cert, key, "--watch"}, "zero-port": {"127.0.0.1:0", cert, key},
		"bind-conflict": {held.Addr().String(), cert, key},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, binary, append([]string{"webhook"}, args...)...)
			out, err := cmd.CombinedOutput()
			if err == nil || ctx.Err() != nil || cmd.ProcessState == nil || !cmd.ProcessState.Exited() || bytes.Contains(out, []byte("BEGIN PRIVATE KEY")) {
				t.Fatalf("expected prompt failure without exposing private key, exit %v", err)
			}
		})
	}
}

func startWebhook(t *testing.T, options ...string) (webhook, *exec.Cmd, <-chan struct{}) {
	t.Helper()
	binary := clientBinary(t)
	config, cert, key := webhookCert(t)
	client := &http.Client{
		Transport:     &http.Transport{TLSClientConfig: config, DisableKeepAlives: true, ExpectContinueTimeout: time.Second},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Timeout:       4 * time.Second,
	}
	l := loopback(t)
	w := webhook{l.Addr().String(), config, client}
	l.Close()
	cmd := exec.CommandContext(t.Context(), binary, append([]string{"webhook", w.address, cert, key}, options...)...)
	var log bytes.Buffer
	cmd.Stdout, cmd.Stderr = &log, &log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-done
		if t.Failed() {
			t.Logf("webhook: %.1024s", log.String())
		}
	})
	start := time.Now()
	for {
		r, err := client.Get("https://" + w.address + "/healthz")
		if err == nil {
			b, err := io.ReadAll(r.Body)
			r.Body.Close()
			if err != nil || r.StatusCode != 200 || strings.TrimSpace(string(b)) != "ok" {
				t.Fatalf("healthz: %d %q %v", r.StatusCode, b, err)
			}
			break
		}
		select {
		case <-done:
			t.Fatal("webhook exited during startup")
		case <-time.After(15 * time.Millisecond):
			if time.Since(start) > 4*time.Second {
				t.Fatal(err)
			}
		}
	}
	return w, cmd, done
}

func TestWebhook(t *testing.T) {
	w, cmd, done := startWebhook(t)
	t.Run("admission", w.admission)
	t.Run("conversion", w.conversion)
	t.Run("transport", w.transport)
	t.Run("shutdown", func(t *testing.T) {
		// Both a stalled handshake and a stalled request must leave room
		// for new admissions, then be interrupted by termination.
		raw, err := net.DialTimeout("tcp", w.address, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer raw.Close()
		slow := w.partial(t)
		defer slow.Close()
		w.review(t, validatePath, admissionRequest("CREATE", greeting("kai", "1", "valid")))
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		select {
		case <-done:
			if !cmd.ProcessState.Success() {
				t.Fatal(cmd.ProcessState)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("shutdown blocked behind unfinished requests")
		}
	})
}

func (w webhook) send(t *testing.T, method, path, media string, data []byte, transfer string, want int) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, "https://"+w.address+path, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if media != "" {
		req.Header.Set("Content-Type", media)
	}
	switch transfer {
	case "chunked":
		req.ContentLength = -1
	case "100-continue":
		req.Header.Set("Expect", transfer)
	}
	r, err := w.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	b, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil || r.StatusCode != want || r.ProtoMajor != 1 || r.ProtoMinor != 1 || r.TLS.Version != tls.VersionTLS13 {
		t.Fatalf("%s %s: %v, got %s %d %.256s, want HTTP/1.1 %d", method, path, err, r.Proto, r.StatusCode, b, want)
	}
	if want == 200 && (method == "POST" || strings.HasPrefix(path, itemPrefix)) && strings.TrimSpace(strings.Split(r.Header.Get("Content-Type"), ";")[0]) != "application/json" {
		t.Fatalf("wrong webhook content type %q", r.Header.Get("Content-Type"))
	}
	return b
}

func (w webhook) partial(t *testing.T) *tls.Conn {
	t.Helper()
	c, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", w.address, w.config)
	if err != nil {
		t.Fatal(err)
	}
	c.SetDeadline(time.Now().Add(8 * time.Second))
	if _, err := io.WriteString(c, "POST /validate-greetings HTTP/1.1\r\nHost: "+w.address+"\r\nContent-Type: application/json\r\nContent-Length: 4096\r\n\r\n{"); err != nil {
		c.Close()
		t.Fatal(err)
	}
	return c
}

func (w webhook) transport(t *testing.T) {
	const media = "application/json"
	for name, tc := range map[string]struct {
		method, path, typ, body string
		code                    int
	}{
		"wrong-method":   {"GET", validatePath, "", "", 405},
		"wrong-path":     {"POST", "/noop", media, "{}", 404},
		"media":          {"POST", validatePath, "text/plain", "{}", 415},
		"missing-media":  {"POST", validatePath, "", "{}", 415},
		"truncated-json": {"POST", validatePath, media, "{", 400},
		"multiple-json":  {"POST", validatePath, media, "{} {}", 400},
		"wrong-envelope": {"POST", convertPath, media, "[]", 400},
	} {
		t.Run(name, func(t *testing.T) { w.send(t, tc.method, tc.path, tc.typ, []byte(tc.body), "", tc.code) })
	}
	t.Run("broken-peers", func(t *testing.T) {
		raw, err := net.DialTimeout("tcp", w.address, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		io.WriteString(raw, "GET /healthz HTTP/1.1\r\n\r\n")
		raw.Close()
		w.partial(t).Close()
		old := w.config.Clone()
		old.MinVersion, old.MaxVersion = tls.VersionTLS12, tls.VersionTLS12
		if c, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", w.address, old); err == nil {
			c.Close()
			t.Fatal("accepted TLS 1.2")
		}
		w.send(t, "GET", "/healthz", "", nil, "", 200)
	})
	request := admissionRequest("CREATE", greeting("kai", "1", "ok"))
	data := webhookJSON(t, reviewEnvelope(validatePath, request))
	body := append(data, bytes.Repeat([]byte(" "), (3<<20)-len(data))...)
	t.Run("chunked-at-limit", func(t *testing.T) {
		reply := w.send(t, "POST", validatePath, media, body, "chunked", 200)
		if webhookResponse(t, validatePath, request, reply)["allowed"] != true {
			t.Fatal("valid admission denied")
		}
	})
	// A fixed-length client may send immediately or wait for 100 Continue.
	// Either way the rejection must reach the client before the socket closes.
	for name, transfer := range map[string]string{"oversize": "", "expect-oversize": "100-continue", "chunked-oversize": "chunked"} {
		t.Run(name, func(t *testing.T) { w.send(t, "POST", validatePath, media, append(body, ' '), transfer, 413) })
	}
}

func webhookJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func reviewEnvelope(path string, request object) object {
	version, kind := "admission.k8s.io/v1", "AdmissionReview"
	if path == convertPath {
		version, kind = "apiextensions.k8s.io/v1", "ConversionReview"
	}
	return object{"apiVersion": version, "kind": kind, "request": request}
}

func webhookResponse(t *testing.T, path string, request object, data []byte) object {
	t.Helper()
	var decoded object
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if !json.Valid(data) || decoder.Decode(&decoded) != nil {
		t.Fatalf("invalid review %.256s", data)
	}
	env := reviewEnvelope(path, request)
	response, ok := decoded["response"].(object)
	if !ok || decoded["apiVersion"] != env["apiVersion"] || decoded["kind"] != env["kind"] || decoded["request"] != nil || response["uid"] != request["uid"] {
		t.Fatalf("review envelope or UID mismatch: %.512s", data)
	}
	return response
}

func (w webhook) review(t *testing.T, path string, request object) object {
	t.Helper()
	data := webhookJSON(t, reviewEnvelope(path, request))
	raw := w.send(t, "POST", path, "application/json; charset=utf-8", data, "", 200)
	return webhookResponse(t, path, request, raw)
}

func admissionRequest(operation string, item object) object {
	request := object{"uid": "admit-" + operation + "-99", "operation": operation, "dryRun": true,
		"kind":     object{"group": "lab.example", "version": "v1", "kind": "Greeting"},
		"resource": object{"group": "lab.example", "version": "v1", "resource": "greetings"},
		"name":     "kai", "namespace": "dev", "object": item}
	if operation != "CREATE" {
		request["oldObject"] = greeting("kai", "1", "old")
	}
	return request
}

func (w webhook) admission(t *testing.T) {
	const patchSpec = `[{"op":"add","path":"/spec","value":{"message":"Hello"}}]`
	const patchMessage = `[{"op":"add","path":"/spec/message","value":"Hello"}]`
	for name, tc := range map[string]struct {
		path, operation string
		spec            any
		allowed         bool
		patch           string
	}{
		"create":            {validatePath, "CREATE", object{"message": "こんにちは 🩸"}, true, ""},
		"update-80":         {validatePath, "UPDATE", object{"message": strings.Repeat("🩸", 80)}, true, ""},
		"update-81":         {validatePath, "UPDATE", object{"message": strings.Repeat("é", 81)}, false, ""},
		"blank":             {validatePath, "CREATE", object{"message": " \n\t\r"}, false, ""},
		"missing":           {validatePath, "CREATE", object{"Message": "case matters"}, false, ""},
		"non-string":        {validatePath, "CREATE", object{"message": false}, false, ""},
		"delete":            {validatePath, "DELETE", nil, true, ""},
		"default-no-spec":   {mutatePath, "CREATE", "absent", true, patchSpec},
		"default-null-spec": {mutatePath, "CREATE", nil, true, patchSpec},
		"default-missing":   {mutatePath, "UPDATE", object{"keep": "value"}, true, patchMessage},
		"default-null":      {mutatePath, "CREATE", object{"message": nil, "keep": true}, true, patchMessage},
		"existing":          {mutatePath, "CREATE", object{"message": "Hello"}, true, ""},
		"empty":             {mutatePath, "UPDATE", object{"message": ""}, true, ""},
		"wrong-type":        {mutatePath, "CREATE", object{"message": []string{"hi"}}, false, ""},
		"delete-unchanged":  {mutatePath, "DELETE", nil, true, ""},
	} {
		t.Run(name, func(t *testing.T) {
			item := greeting("kai", "2", "original")
			item["spec"] = tc.spec
			if tc.spec == "absent" {
				delete(item, "spec")
			}
			if tc.operation == "DELETE" {
				item = nil
			}
			request := admissionRequest(tc.operation, item)
			if tc.operation == "UPDATE" {
				request["dryRun"] = false
			}
			response := w.review(t, tc.path, request)
			if response["allowed"] != tc.allowed {
				t.Fatalf("wrong decision: %v", response)
			}
			if !tc.allowed {
				status, _ := response["status"].(object)
				if status["code"] != json.Number("422") || status["reason"] != "Invalid" {
					t.Fatalf("wrong denial: %v", status)
				}
			}
			if tc.patch == "" {
				if response["patch"] != nil || response["patchType"] != nil || response["warnings"] != nil {
					t.Fatalf("unexpected mutation or warning: %v", response)
				}
				return
			}
			if response["patchType"] != "JSONPatch" || !reflect.DeepEqual(response["warnings"], []any{"defaulted spec.message to Hello"}) {
				t.Fatalf("wrong patch metadata: %v", response)
			}
			encoded, _ := response["patch"].(string)
			patch, err := base64.StdEncoding.DecodeString(encoded)
			if err != nil {
				t.Fatal(err)
			}
			checkClientJSON(t, patch, tc.patch)
		})
	}
	for name, corrupt := range map[string]func(object){
		"version":        func(e object) { e["apiVersion"] = "admission.k8s.io/v1beta1" },
		"kind":           func(e object) { e["kind"] = "ConversionReview" },
		"request":        func(e object) { delete(e, "request") },
		"uid":            func(e object) { e["request"].(object)["uid"] = "" },
		"operation":      func(e object) { e["request"].(object)["operation"] = "CONNECT" },
		"missing-object": func(e object) { delete(e["request"].(object), "object") },
		"object-kind":    func(e object) { e["request"].(object)["object"].(object)["kind"] = "ConfigMap" },
		"resource":       func(e object) { e["request"].(object)["resource"].(object)["resource"] = "others" },
		"request-kind":   func(e object) { e["request"].(object)["kind"].(object)["version"] = "v2" },
	} {
		t.Run("bad-"+name, func(t *testing.T) {
			env := reviewEnvelope(validatePath, admissionRequest("CREATE", greeting("kai", "2", "valid")))
			corrupt(env)
			w.send(t, "POST", validatePath, "application/json", webhookJSON(t, env), "", 400)
		})
	}
}

func (w webhook) conversion(t *testing.T) {
	item := func(version, name string) object {
		value := "Olá, \"世界\"\n🩸"
		o := greeting(name, "27", value, "other.example/keep")
		if version == betaVersion {
			o["apiVersion"] = betaVersion
			o["spec"] = object{"text": value}
		}
		o["spec"].(object)["extra"] = []any{json.Number("9007199254740993"), true, nil, object{"message": "nested"}}
		o["metadata"].(object)["annotations"] = object{"keep": "text"}
		o["status"] = object{"message": "unchanged"}
		return o
	}
	request := func(version string, items ...object) object {
		return object{"uid": "convert-" + version, "desiredAPIVersion": version, "objects": append([]object{}, items...)}
	}
	for name, target := range map[string]string{"upgrade": personVersion, "downgrade": betaVersion, "empty": personVersion, "apiserver-envelope": personVersion} {
		t.Run(name, func(t *testing.T) {
			input := []object{item(personVersion, "first"), item(betaVersion, "second")}
			want := []object{item(target, "first"), item(target, "second")}
			if name == "empty" {
				input, want = []object{}, []object{}
			}
			req := request(target, input...)
			env := reviewEnvelope(convertPath, req)
			if name == "apiserver-envelope" {
				// kube-apiserver 1.37 includes a zero-valued response in conversion requests.
				env["response"] = object{"uid": "", "convertedObjects": nil, "result": object{"metadata": object{}}}
			}
			raw := w.send(t, "POST", convertPath, "application/json; charset=utf-8", webhookJSON(t, env), "", 200)
			response := webhookResponse(t, convertPath, req, raw)
			result, _ := response["result"].(object)
			if result["status"] != "Success" {
				t.Fatalf("conversion failed: %v", response)
			}
			checkClientJSON(t, webhookJSON(t, response["convertedObjects"]), string(webhookJSON(t, want)))
		})
	}
	for name, corrupt := range map[string]func(object){
		"collision":       func(o object) { o["spec"].(object)["message"] = "already here" },
		"unknown-version": func(o object) { o["apiVersion"] = "lab.example/v2" },
		"wrong-kind":      func(o object) { o["kind"] = "Other" },
		"missing-name":    func(o object) { delete(o["metadata"].(object), "name") },
		"missing-spec":    func(o object) { delete(o, "spec") },
		"wrong-type":      func(o object) { o["spec"].(object)["text"] = false },
		"unknown-target":  nil,
	} {
		t.Run("reject-"+name, func(t *testing.T) {
			bad := item(betaVersion, "second")
			req := request(personVersion, item(betaVersion, "first"), bad)
			if corrupt != nil {
				corrupt(bad)
			} else {
				req = request("lab.example/v2")
			}
			response := w.review(t, convertPath, req)
			result, _ := response["result"].(object)
			// A failed batch still has a convertedObjects array, always empty.
			if result["status"] != "Failure" || !reflect.DeepEqual(response["convertedObjects"], []any{}) {
				t.Fatalf("expected atomic failure: %v", response)
			}
		})
	}
	for _, field := range []string{"uid", "objects", "desiredAPIVersion"} {
		t.Run("missing-"+field, func(t *testing.T) {
			req := request(personVersion)
			delete(req, field)
			w.send(t, "POST", convertPath, "application/json", webhookJSON(t, reviewEnvelope(convertPath, req)), "", 400)
		})
	}
}
