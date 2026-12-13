package contract

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xogtatech/artio-ingest/artio-secrets"
	"github.com/xogtatech/artio-ingest/artio-secrets/secretenv"
)

// secretFile hands a test's secret over the way a deployment does: in an
// owner-only file that NAME_FILE names. The plain variable is refused unless
// the operator opts in (artio-secrets/secretenv).
func secretFile(t *testing.T, name, value string) {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(value+"\n"), 0o400); err != nil {
		t.Fatal(err)
	}
	t.Setenv(name+"_FILE", p)
}

// A connection's env:NAME supplied as the plain variable is refused by
// default, naming NAME_FILE and the opt-in, and accepted when opted in.
func TestAPlainVariableIsRefusedUnlessOptedIn(t *testing.T) {
	t.Setenv(secretenv.AllowEnvVar, "")
	t.Setenv(secretenv.RequireFilesVar, "")
	t.Setenv("STRICT_URL", "postgres://app:pw@db/x")
	c := &Connections{Connections: map[string]Connection{"x": {URLRef: "env:STRICT_URL"}}}
	err := c.Resolve(context.Background(), secrets.New(nil))
	if err == nil || !strings.Contains(err.Error(), "read from files by default") || !strings.Contains(err.Error(), "STRICT_URL_FILE") ||
		!strings.Contains(err.Error(), "-allow-env-secrets") || strings.Contains(err.Error(), "pw@") {
		t.Fatalf("default: %v", err)
	}
	t.Setenv(secretenv.AllowEnvVar, "1")
	c = &Connections{Connections: map[string]Connection{"x": {URLRef: "env:STRICT_URL"}}}
	if err := c.Resolve(context.Background(), secrets.New(nil)); err != nil || c.Connections["x"].URL != "postgres://app:pw@db/x" {
		t.Fatalf("opted in: %v", err)
	}
}
