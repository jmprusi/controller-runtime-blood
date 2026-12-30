//go:build envtest

package integration

import (
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"testing"
)

func TestKubernetesEnvtestUsers(t *testing.T) {
	config, env := startDisposableAPI(t, nil)
	writer, err := env.AddUser(envtest.User{Name: "writer", Groups: []string{"operators", "team-a"}}, nil)
	checkAPI(t, err)
	reader, err := env.AddUser(envtest.User{Name: "reader"}, nil)
	checkAPI(t, err)
	checkAPI(t, verifyFixtureUsers(t.Context(), config, writer.Config(), reader.Config()))
}
