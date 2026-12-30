//go:build bloodenvtest && (darwin || linux)

package integration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// The launcher runs one trusted executable without arguments. Re-enter
// this test binary in probe mode to observe the child environment, issue
// a verified API write, or force a controlled exit. No shell is involved.
func TestMain(m *testing.M) {
	if len(os.Args) == 1 && os.Getenv("BLOOD_ENVTEST_ENDPOINT") != "" && os.Getenv("BLOOD_ENVTEST_DIR") != "" {
		os.Exit(nativeEnvironmentProbe())
	}
	os.Exit(m.Run())
}

func nativeEnvironmentProbe() int {
	dir := os.Getenv("BLOOD_ENVTEST_DIR")
	root := filepath.Dir(dir)
	tmp := filepath.Join(root, "tmp")
	if !filepath.IsAbs(dir) || filepath.Base(dir) != "client" || os.Getenv("PATH") != "" || os.Getenv("KUBECONFIG") != "" ||
		os.Getenv("BLOOD_ENVTEST_CANARY") != "" || os.Getenv("HOME") != tmp || os.Getenv("TMPDIR") != tmp {
		return 11
	}
	if cwd, err := os.Getwd(); err != nil || cwd != tmp {
		return 12
	}
	endpoint := os.Getenv("BLOOD_ENVTEST_ENDPOINT")
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() != "127.0.0.1" || u.Scheme != "https" || u.Port() == "" || u.Path != "" || u.User != nil {
		return 13
	}
	issuer := filepath.Join(root, "server", "issuer")
	for _, path := range []string{
		root, dir, filepath.Join(dir, "ca.crt"), filepath.Join(dir, "token"),
		filepath.Join(root, "server", "tokens.csv"), filepath.Join(root, "server", "sa.key"), filepath.Join(root, "server", "tls.key"),
		issuer, filepath.Join(issuer, "ca.crt"), filepath.Join(issuer, "ca.key"), filepath.Join(issuer, "ca.der"),
	} {
		info, err := os.Lstat(path)
		if err != nil || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 {
			return 14
		}
	}
	clientCA, err := os.ReadFile(filepath.Join(issuer, "ca.crt"))
	if err != nil {
		return 34
	}
	servingCA, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	if err != nil || len(clientCA) == 0 || bytes.Equal(clientCA, servingCA) {
		return 35
	}
	switch filepath.Base(root) {
	case "failed":
		return 23
	case "aborted":
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		return 24
	case "timeout", "interrupted":
		if os.WriteFile(filepath.Join(tmp, "ready"), []byte("ready"), 0600) != nil {
			return 25
		}
		time.Sleep(40 * time.Second)
		return 26
	case "users":
		return nativeUsersProbe(endpoint, dir)
	case "success":
		if _, err := os.Lstat(filepath.Join(dir, "users")); !errors.Is(err, os.ErrNotExist) {
			return 28
		}
	default:
		return 27
	}
	cfg := &rest.Config{Host: endpoint, TLSClientConfig: rest.TLSClientConfig{CAFile: filepath.Join(dir, "ca.crt")}, BearerTokenFile: filepath.Join(dir, "token"), Timeout: 5 * time.Second}
	api, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return 15
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	const ns = "native-test"
	_, err = api.CoreV1().Namespaces().Create(ctx, &core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
	if err != nil {
		return 16
	}
	cm, err := api.CoreV1().ConfigMaps(ns).Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "proof"}, Data: map[string]string{"value": "present"}}, metav1.CreateOptions{})
	if err != nil {
		return 17
	}
	if cm.UID == "" || cm.ResourceVersion == "" {
		return 18
	}
	got, err := api.CoreV1().ConfigMaps(ns).Get(ctx, "proof", metav1.GetOptions{})
	if err != nil || got.UID != cm.UID || got.Data["value"] != "present" {
		return 19
	}
	return 0
}

func nativeUsersProbe(endpoint, dir string) int {
	users := filepath.Join(dir, "users")
	for _, path := range []string{users, filepath.Join(users, "writer"), filepath.Join(users, "reader"), filepath.Join(users, "writer", "token"), filepath.Join(users, "reader", "token")} {
		info, err := os.Lstat(path)
		if err != nil || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 {
			return 31
		}
		if filepath.Base(path) == "token" {
			if !info.Mode().IsRegular() || info.Size() != 44 {
				return 32
			}
		} else if !info.IsDir() {
			return 33
		}
	}
	config := func(token string) *rest.Config {
		return &rest.Config{Host: endpoint, TLSClientConfig: rest.TLSClientConfig{CAFile: filepath.Join(dir, "ca.crt")}, BearerTokenFile: token, Timeout: 5 * time.Second}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := verifyFixtureUsers(ctx, config(filepath.Join(dir, "token")), config(filepath.Join(users, "writer", "token")), config(filepath.Join(users, "reader", "token"))); err != nil {
		return 34
	}
	return 0
}

func localPhysicalPath(t *testing.T, path string) string {
	t.Helper()
	full, err := filepath.Abs(path)
	if err != nil {
		t.Fatal(err)
	}
	real, err := filepath.EvalSymlinks(full)
	if err != nil {
		t.Fatal(err)
	}
	return real
}

func nativeLaunch(t *testing.T, root, binary string, timeout int) *exec.Cmd {
	t.Helper()
	assets := localPhysicalPath(t, "../../.tools/envtest-1.37.0")
	supervisor := localPhysicalPath(t, "../../.build/blood-envtest")
	ctx, cancel := context.WithTimeout(t.Context(), 70*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, supervisor, assets, root, binary, fmt.Sprintf("--timeout-ms=%d", timeout))
	cmd.Env = []string{"PATH=", "KUBECONFIG=/nonexistent-instrumented-config", "BLOOD_ENVTEST_CANARY=do-not-inherit", "HOME=" + filepath.Dir(root)}
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 5 * time.Second
	return cmd
}

var supervisorStarted = regexp.MustCompile(`^blood-envtest: started (etcd|kube-apiserver|test) ([1-9][0-9]*)$`)

func verifyNativeExit(t *testing.T, cmd *exec.Cmd, root string, out []byte, err error, want int) {
	t.Helper()
	verifyLaunch(t, cmd, root, out, err, want, "etcd,kube-apiserver,test")
}

func verifyLaunch(t *testing.T, cmd *exec.Cmd, root string, out []byte, err error, want int, started string) {
	t.Helper()
	if _, e := os.Lstat(root); !errors.Is(e, os.ErrNotExist) {
		t.Error("private test directory survived shutdown")
	}
	var roles []string
	var diagnostic []string
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := supervisorStarted.FindStringSubmatch(line)
		if len(fields) != 3 {
			if len(line) > 180 || !strings.HasPrefix(line, "blood-envtest: ") || strings.ContainsAny(line, "/,=") || strings.Contains(line, "do-not-inherit") {
				t.Fatal("unexpected supervisor output (redacted)")
			}
			diagnostic = append(diagnostic, line)
			continue
		}
		pid, e := strconv.Atoi(fields[2])
		if e != nil || pid <= 1 {
			t.Fatal("invalid PID in supervisor output")
		}
		if e = syscall.Kill(pid, 0); !errors.Is(e, syscall.ESRCH) {
			t.Errorf("%s child PID %d is still present (%v)", fields[1], pid, e)
		}
		roles = append(roles, fields[1])
	}
	if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != want || strings.Join(roles, ",") != started {
		t.Fatalf("supervisor returned %v, expected %d; children %v, diagnostics %v", err, want, roles, diagnostic)
	}
	if want == 0 && len(diagnostic) != 0 {
		t.Error("unexpected diagnostics on clean exit")
	}
}

func TestBloodEnvtestSupervisor(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name          string
		timeout, code int
	}{
		{"success", 20000, 0}, {"failed", 10000, 1}, {"aborted", 10000, 1}, {"timeout", 600, 124}, {"interrupted", 20000, 143},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(localPhysicalPath(t, t.TempDir()), tc.name)
			cmd := nativeLaunch(t, root, localPhysicalPath(t, self), tc.timeout)
			var output bytes.Buffer
			cmd.Stdout = &output
			cmd.Stderr = &output
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			if tc.name == "interrupted" {
				ticker := time.NewTicker(20 * time.Millisecond)
				defer ticker.Stop()
				for {
					select {
					case err := <-done:
						verifyNativeExit(t, cmd, root, output.Bytes(), err, tc.code)
						t.Fatal("test process never became ready")
					case <-ticker.C:
					}
					if _, e := os.Stat(filepath.Join(root, "tmp", "ready")); e == nil {
						break
					}
				}
				if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
					t.Error(err)
				}
			}
			err := <-done
			verifyNativeExit(t, cmd, root, output.Bytes(), err, tc.code)
			if tc.name == "failed" && !strings.Contains(output.String(), "test exited with code 23") {
				t.Error("missing child exit status")
			}
			if tc.name == "timeout" && !strings.Contains(output.String(), "test timed out") {
				t.Error("wrong deadline")
			}
		})
	}
}

func launchWithUsers(t *testing.T, root, binary string) *exec.Cmd {
	t.Helper()
	cmd := nativeLaunch(t, root, binary, 30000)
	cmd.Args = append(cmd.Args, "--user=writer,operators,team-a", "--user=reader")
	return cmd
}

// Both this test and TestKubernetesEnvtestUsers run verifyFixtureUsers.
func TestBloodEnvtestUsers(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(localPhysicalPath(t, t.TempDir()), "users")
	cmd := launchWithUsers(t, root, localPhysicalPath(t, self))
	out, err := cmd.CombinedOutput()
	verifyNativeExit(t, cmd, root, out, err, 0)
}

func TestBloodEnvtestRejectUsers(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"--user=writer,system:masters"},
		{"--user=blood-envtest"},
		{"--user=../escape"},
		{"--user=writer,operators", "--user=writer"},
		{"--user=writer,team,team"},
		{"--user=writer,admin\nuser"},
	} {
		root := filepath.Join(localPhysicalPath(t, t.TempDir()), "invalid-users")
		cmd := nativeLaunch(t, root, localPhysicalPath(t, self), 5000)
		cmd.Args = append(cmd.Args, args...)
		out, err := cmd.CombinedOutput()
		if err == nil || bytes.Contains(out, []byte("started")) {
			t.Fatal("invalid user accepted")
		}
		if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("invalid users left a workspace")
		}
	}
}

// The child uses only the Blood test package, manager, and transport. Go
// observes process state, exit status, and cleanup from outside the fixture.
func TestBloodEnvtestNativeClient(t *testing.T) {
	root := filepath.Join(localPhysicalPath(t, t.TempDir()), "native")
	cmd := launchWithUsers(t, root, localPhysicalPath(t, "../../.build/nativeclient"))
	out, err := cmd.CombinedOutput()
	verifyNativeExit(t, cmd, root, out, err, 0)
}

// Reject bad test inputs before starting either server. No script is run.
func TestBloodEnvtestLaunchFailure(t *testing.T) {
	for _, tc := range []struct {
		name, contents string
		mode           os.FileMode
	}{
		{"script", "#!/invalid-interpreter\n", 0700},
		{"text", "plain text without a shebang", 0700},
		{"unsafe-mode", "\x7fELF\x02\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00", 0702},
		{"invalid-image", "\x7fELF\x00", 0700},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := localPhysicalPath(t, t.TempDir())
			path := filepath.Join(dir, "fixture")
			if err := os.WriteFile(path, []byte(tc.contents), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(path, tc.mode); err != nil {
				t.Fatal(err)
			}
			root := filepath.Join(dir, "private")
			cmd := nativeLaunch(t, root, path, 5000)
			out, err := cmd.CombinedOutput()
			verifyLaunch(t, cmd, root, out, err, 1, "")
			if !bytes.Contains(out, []byte("test not a trusted executable")) {
				t.Fatal("failure did not identify the rejected test executable")
			}
		})
	}
}

// A real executable in the server slot fails because servers do not
// inherit the fixture credentials. Assert that an already ready etcd is
// reaped and the private workspace disappears on that path as well.
func TestBloodEnvtestServerExit(t *testing.T) {
	parent := localPhysicalPath(t, t.TempDir())
	assets := filepath.Join(parent, "assets")
	if err := os.Mkdir(assets, 0700); err != nil {
		t.Fatal(err)
	}
	binary := localPhysicalPath(t, "../../.build/nativeclient")
	for role, src := range map[string]string{
		"etcd": localPhysicalPath(t, "../../.tools/envtest-1.37.0/etcd"), "kube-apiserver": binary,
	} {
		in, err := os.Open(src)
		if err != nil {
			t.Fatal(err)
		}
		dst, err := os.OpenFile(filepath.Join(assets, role), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0700)
		if err != nil {
			in.Close()
			t.Fatal(err)
		}
		_, copyErr := io.Copy(dst, in)
		if err := errors.Join(copyErr, dst.Close(), in.Close()); err != nil {
			t.Fatal(err)
		}
	}
	root := filepath.Join(parent, "fixture")
	cmd := nativeLaunch(t, root, binary, 5000)
	cmd.Args[1] = assets
	out, err := cmd.CombinedOutput()
	verifyLaunch(t, cmd, root, out, err, 1, "etcd,kube-apiserver")
	if !bytes.Contains(out, []byte("kube-apiserver exited with code 31")) {
		t.Fatal("wrong server exit")
	}
}

func TestBloodEnvtestExistingWorkspace(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := localPhysicalPath(t, t.TempDir())
	keep := filepath.Join(dir, "untouched")
	if err := os.WriteFile(keep, []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	for _, root := range []string{dir, link, filepath.Join(link, "not-created"), dir + "/../test", "relative"} {
		cmd := nativeLaunch(t, root, localPhysicalPath(t, self), 5000)
		out, err := cmd.CombinedOutput()
		if err == nil || bytes.Contains(out, []byte("started")) {
			t.Error("launcher accepted an unsafe workspace")
		}
		data, err := os.ReadFile(keep)
		if err != nil || string(data) != "existing" {
			t.Fatal("pre-existing file changed")
		}
	}
}
