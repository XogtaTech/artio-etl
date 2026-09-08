package targets

import (
	"os"
	"path/filepath"
	"testing"
)

// Promoting a staged table over an existing one.
//
// The previous version moves aside and must survive until the new data is
// actually in place. The removal used to be deferred, which is the one shape
// that gets this exactly backwards: a deferred call does not run on a crash —
// so the claim held there — but it does run on a returned error, and the
// second rename failing is the likely failure, not the unlikely one. A full
// disk deleted the only remaining copy of the table on the way out.
func TestAFailedPromotionLeavesThePreviousTableInPlace(t *testing.T) {
	root := t.TempDir()
	final := filepath.Join(root, "gold", "customer_dim")
	if err := os.MkdirAll(final, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(final, "part-0.csv"), []byte("yesterday\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// A staging directory that is not there: the second rename fails, which is
	// the path that used to take the previous data with it.
	err := promote(filepath.Join(root, ".staging", "never-written"), final)
	if err == nil {
		t.Fatal("promoting a missing staging directory must fail")
	}

	body, readErr := os.ReadFile(filepath.Join(final, "part-0.csv"))
	if readErr != nil {
		t.Fatalf("the previous table is gone after a failed promotion: %v", readErr)
	}
	if string(body) != "yesterday\n" {
		t.Fatalf("the previous table changed: %q", body)
	}

	// And nothing is left lying beside it, since the restore succeeded.
	entries, err2 := os.ReadDir(filepath.Join(root, "gold"))
	if err2 != nil {
		t.Fatal(err2)
	}
	if len(entries) != 1 || entries[0].Name() != "customer_dim" {
		names := []string{}
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("gold/ holds %v, want only the restored table", names)
	}
}

func TestASuccessfulPromotionReplacesTheDataAndClearsTheBackup(t *testing.T) {
	root := t.TempDir()
	final := filepath.Join(root, "gold", "customer_dim")
	if err := os.MkdirAll(final, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(final, "part-0.csv"), []byte("yesterday\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	staging := filepath.Join(root, ".staging", "customer_dim-1")
	if err := os.MkdirAll(staging, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staging, "part-0.csv"), []byte("today\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := promote(staging, final); err != nil {
		t.Fatalf("promote: %v", err)
	}
	body, err := os.ReadFile(filepath.Join(final, "part-0.csv"))
	if err != nil || string(body) != "today\n" {
		t.Fatalf("final holds %q, %v", body, err)
	}

	entries, err := os.ReadDir(filepath.Join(root, "gold"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("the replaced copy was left behind: %d entries in gold/", len(entries))
	}
}

// The first write of a table has nothing to move aside.
func TestPromotingIntoAnEmptyPlaceWorks(t *testing.T) {
	root := t.TempDir()
	staging := filepath.Join(root, ".staging", "new-1")
	if err := os.MkdirAll(staging, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staging, "part-0.csv"), []byte("first\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	final := filepath.Join(root, "gold", "brand_new")
	if err := promote(staging, final); err != nil {
		t.Fatalf("promote: %v", err)
	}
	if body, err := os.ReadFile(filepath.Join(final, "part-0.csv")); err != nil || string(body) != "first\n" {
		t.Fatalf("final holds %q, %v", body, err)
	}
}
