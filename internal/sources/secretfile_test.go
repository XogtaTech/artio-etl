package sources

import (
	"os"
	"path/filepath"
	"testing"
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
