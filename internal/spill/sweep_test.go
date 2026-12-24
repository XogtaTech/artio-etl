//go:build unix

package spill

import (
	"bufio"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// TestMain lets this binary be the other process: it spills into the directory
// it is given, says so, and waits to be killed.
func TestMain(m *testing.M) {
	if dir := os.Getenv("ARTIO_SPILL_CHILD"); dir != "" {
		r, err := NewRun(dir, "child", 2, fields(), 1)
		if err == nil {
			err = r.AppendRow(0, sampleRow(1), 0)
		}
		if err != nil {
			panic(err)
		}
		os.Stdout.WriteString(r.Dir() + "\n")
		_, _ = os.Stdin.Read(make([]byte, 1))
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func spillingProcess(t *testing.T, dir string) (*exec.Cmd, string) {
	t.Helper()
	cmd := exec.Command(os.Args[0]) // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
	cmd.Env = append(os.Environ(), "ARTIO_SPILL_CHILD="+dir)
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { in.Close(); _ = cmd.Process.Kill(); _ = cmd.Wait() })
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	return cmd, line[:len(line)-1]
}

func sweep(t *testing.T, dir string, want ...string) {
	t.Helper()
	got, err := Sweep(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) || (len(want) == 1 && got[0] != want[0]) {
		t.Fatalf("swept %v, want %v", got, want)
	}
}

func exists(path string) bool { _, err := os.Lstat(path); return err == nil }

func TestASweepTakesWhatAKilledProcessLeftAndNothingElse(t *testing.T) {
	dir := t.TempDir()
	if !canLock(dir) {
		t.Skip("the temporary directory is on no local disk")
	}
	// What is not ours to take: another tool's directory, a file and a link
	// with our prefix, a directory with no lock file.
	other := filepath.Join(dir, "other-tool")
	file := filepath.Join(dir, dirPrefix+"file")
	link := filepath.Join(dir, dirPrefix+"link")
	bare := filepath.Join(dir, dirPrefix+"bare")
	for _, d := range []string{other, bare} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{file, filepath.Join(other, lockName)} {
		if err := os.WriteFile(f, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(other, link); err != nil {
		t.Fatal(err)
	}

	mine, err := NewRun(dir, "mine", 1, fields(), 1)
	if err != nil {
		t.Fatal(err)
	}
	live, liveDir := spillingProcess(t, dir)
	killed, killedDir := spillingProcess(t, dir)
	sweep(t, dir) // three live runs, two of them another process's

	if err := killed.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = killed.Wait()
	sweep(t, dir, killedDir)
	if exists(killedDir) {
		t.Error("the killed process's files are still there")
	}
	for _, p := range []string{mine.Dir(), liveDir, other, file, link, bare} {
		if !exists(p) {
			t.Errorf("%s was removed", p)
		}
	}
	// The live runs still work, and what they leave is taken once they end.
	if err := mine.AppendRow(0, sampleRow(1), 0); err != nil {
		t.Error(err)
	}
	own := mine.Dir()
	if err := mine.Close(); err != nil || exists(own) {
		t.Errorf("a closed run left its directory: %v", err)
	}
	_ = live.Process.Kill()
	_ = live.Wait()
	sweep(t, dir, liveDir)
}
