package cdcserve

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
)

// servedOnce runs the built binary's serve until it has caught up, under a
// budget, and returns the most memory it held and its log. With kill it is
// killed as soon as it begins to apply a transaction from disk.
func servedOnce(t *testing.T, bin string, f files, budget, spill string, kill bool) (rss int64, log string) {
	t.Helper()
	cmd := exec.Command(bin, "serve", f.doc, "--connections-file", f.conns, "--catalogs-file", f.cats, // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		"--batch-interval", "100ms", "--exit-when-caught-up", "--memory", budget, "--spill-dir", spill)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	for sc := bufio.NewScanner(stderr); sc.Scan(); {
		out.WriteString(sc.Text() + "\n")
		// The last line comes after the last commit.
		rss = max(rss, highWater(cmd.Process.Pid))
		if kill && strings.Contains(sc.Text(), "applied from disk") {
			_ = cmd.Process.Kill()
		}
	}
	err = cmd.Wait()
	if kill {
		return 0, out.String()
	}
	if err != nil {
		t.Fatalf("serve --memory %s: %v\n%s", budget, err, out.String())
	}
	if left, _ := os.ReadDir(spill); len(left) != 0 {
		names, _ := filepath.Glob(filepath.Join(spill, "*"))
		t.Errorf("spill files are left: %v", names)
	}
	usage := int64(cmd.ProcessState.SysUsage().(*syscall.Rusage).Maxrss)
	if runtime.GOOS == "darwin" {
		return usage, out.String()
	}
	if rss == 0 {
		t.Fatal("the process's memory was never read from /proc")
	}
	t.Logf("VmHWM %d MiB, ru_maxrss %d MiB", rss>>20, usage>>10)
	return rss, out.String()
}

// highWater is the most a running process has had resident, in bytes, from
// /proc, or 0 where there is none. On Linux getrusage's figure for a child also
// counts what this process, its parent, held when it was forked.
func highWater(pid int) int64 {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(raw), "\n") {
		var kib int64
		if _, err := fmt.Sscanf(line, "VmHWM: %d kB", &kib); err == nil {
			return kib << 10
		}
	}
	return 0
}

// oversizedTx is the scenario both databases run once one transaction far
// larger than the budget is in the log: a run killed while it applies it, and
// one that finishes. Nothing of the transaction may be in the target between
// the two, and all of it after.
func oversizedTx(t *testing.T, f files, before int, lake func() (map[int64]string, error), equal func()) {
	t.Helper()
	bin := buildBinary(t, "")
	const budget = 256 << 20
	spill := t.TempDir()
	servedOnce(t, bin, f, "256MiB", spill, true)
	if left, _ := os.ReadDir(spill); len(left) == 0 {
		t.Fatal("the killed run left no spill files, so nothing shows that the next one removes them")
	}
	held, err := lake()
	if err != nil {
		t.Fatal(err)
	}
	if len(held) != before {
		t.Fatalf("a killed run left %d rows, want the %d of the last commit", len(held), before)
	}
	rss, log := servedOnce(t, bin, f, "256MiB", spill, false)
	equal()
	if !strings.Contains(log, "applied from disk") {
		t.Errorf("the transaction was not spilled:\n%s", log)
	}
	if !strings.Contains(log, "removed the spill files of a run that was killed") {
		t.Errorf("the killed run's spill files were not reported removed:\n%s", log)
	}
	// The process is more than what the budget counts; held whole, this
	// transaction takes more than four times the budget.
	t.Logf("one transaction under a budget of 256 MiB: peak resident %d MiB", rss>>20)
	if rss > 2*budget {
		t.Errorf("the run held %d MiB under a budget of 256", rss>>20)
	}
}
