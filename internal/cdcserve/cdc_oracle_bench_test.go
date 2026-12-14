package cdcserve

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"sync"
	"testing"
	"time"
)

// The throughput and latency measurement behind the Oracle numbers in
// docs/CDC.md. It runs the real binary as a subprocess, so its resident memory
// is the process's, and is off unless ARTIO_CDC_ORACLE_BENCH=1:
//
//	ARTIO_CDC_ORACLE_BENCH=1 ARTIO_CDC_ORACLE_DSN=... go test ./internal/cdcserve -run LiveOracleBench -v -timeout 60m
//
// Redo logs of 512 MB (ALTER DATABASE ADD LOGFILE GROUP 3 ('.../redo03.log')
// SIZE 512M, three groups, the 10 MB ones dropped) are what the published
// numbers used; the image's default is 10 MB, which the cycle-cost
// measurement also reports.
func TestLiveOracleBenchThroughputAndLatency(t *testing.T) {
	if os.Getenv("ARTIO_CDC_ORACLE_BENCH") != "1" {
		t.Skip("ARTIO_CDC_ORACLE_BENCH is not 1")
	}
	for _, phase := range []struct {
		name  string
		txs   int
		every time.Duration
	}{
		{"burst: 1M changes as fast as Oracle writes them", 1000, 0},
		{"paced: 5k changes/s for 20s", 100, 200 * time.Millisecond},
	} {
		t.Run(phase.name, func(t *testing.T) { oraBenchOnce(t, phase.name, phase.txs, phase.every) })
	}
}

// writeLoad runs txs transactions of 1000 changes each (400 inserts, 400
// updates, 200 deletes), pausing every between them.
func (e *oraLive) writeLoad(txs int, every time.Duration) {
	ctx := context.Background()
	for i := 0; i < txs; i++ {
		start := time.Now()
		base := int64(10_000_000 + i*400)
		upd := int64(1 + (i*400)%99_000)
		del := int64(10_000_000 + (i-3)*400)
		tx, err := e.db.BeginTx(ctx, nil)
		if err != nil {
			e.t.Fatal(err)
		}
		qs := []string{
			fmt.Sprintf(`INSERT INTO %s SELECT %d + LEVEL - 1, 'n' || (%d + LEVEL - 1), %d + LEVEL - 1 FROM DUAL CONNECT BY LEVEL <= 400`, e.qt(), base, base, base),
			fmt.Sprintf(`UPDATE %s SET amount = amount + 1 WHERE id BETWEEN %d AND %d`, e.qt(), upd, upd+399),
		}
		if i >= 3 {
			qs = append(qs, fmt.Sprintf(`DELETE FROM %s WHERE id BETWEEN %d AND %d`, e.qt(), del, del+199))
		}
		for _, q := range qs {
			if _, err := tx.ExecContext(ctx, q); err != nil {
				e.t.Fatalf("%s: %v", q, err)
			}
		}
		if err := tx.Commit(); err != nil {
			e.t.Fatal(err)
		}
		if every > 0 {
			if d := every - time.Since(start); d > 0 {
				time.Sleep(d)
			}
		}
	}
}

func oraBenchOnce(t *testing.T, name string, txs int, every time.Duration) {
	e := newOraLive(t, "cdc_bench")
	e.create(100_000)
	p := e.proc(t, e.doc(replaceLoad("merge-on-read")))
	p.start()
	var peak int
	var mu sync.Mutex
	stopRSS := make(chan struct{})
	go func() {
		for {
			select {
			case <-stopRSS:
				return
			case <-time.After(100 * time.Millisecond):
				r := rssKB(p.cmd.Process.Pid)
				mu.Lock()
				peak = max(peak, r)
				mu.Unlock()
			}
		}
	}()
	eventually(t, 10*time.Minute, "streaming", func() bool { r, ok := p.metrics(); return ok && r.State == "streaming" })

	t0 := time.Now()
	e.writeLoad(txs, every)
	wrote := time.Since(t0)
	want := int64(txs * 1000)
	want -= int64(3 * 200) // the first three transactions delete nothing
	var rep BlockReport
	eventually(t, 30*time.Minute, "the stream to drain", func() bool {
		rep, _ = p.metrics()
		return rep.Changes >= want && rep.CaughtUp
	})
	drained := time.Since(t0)
	e.waitEqual(5 * time.Minute)
	close(stopRSS)
	_ = p.cmd.Process.Signal(os_SIGTERM)
	_ = p.cmd.Wait()
	mu.Lock()
	t.Logf("%s | wrote %d changes in %s, drained %s after start: %.0f changes/s end to end (%.0f/s written); %d batches; latency p50 %dms p99 %dms; peak RSS %d MB; target equals source",
		name, rep.Changes, wrote.Round(time.Millisecond), drained.Round(time.Millisecond),
		float64(rep.Changes)/drained.Seconds(), float64(rep.Changes)/wrote.Seconds(), rep.Batches, rep.LatencyP50Ms, rep.LatencyP99Ms, peak/1024)
	mu.Unlock()
	oraCycleCost(t, e)
}

// oraCycleCost is what one mining cycle costs the database, separate from any
// change volume: naming the logs, START_LOGMNR, a filtered read of
// V$LOGMNR_CONTENTS that finds nothing, END_LOGMNR, from the first SCN of the
// current log (the dearest start: LogMiner reads the file from its beginning)
// and from the last second.
func oraCycleCost(t *testing.T, e *oraLive) {
	ctx := context.Background()
	db, err := sql.Open("oracle", e.url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, s := range []string{`ALTER SESSION SET NLS_CALENDAR = 'GREGORIAN'`, `ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'`} {
		if _, err := conn.ExecContext(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	measure := func(label string, startOf func() int64) {
		var list, start, query, end, total []float64
		ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
		for i := 0; i < 11; i++ {
			from := startOf()
			var to int64
			_ = conn.QueryRowContext(ctx, `SELECT CURRENT_SCN FROM V$DATABASE`).Scan(&to)
			t0 := time.Now()
			rows, err := conn.QueryContext(ctx, `SELECT MIN(f.MEMBER) FROM V$LOG l JOIN V$LOGFILE f ON f.GROUP# = l.GROUP# WHERE l.STATUS = 'CURRENT' GROUP BY l.SEQUENCE#`)
			if err != nil {
				t.Fatal(err)
			}
			var member string
			for rows.Next() {
				_ = rows.Scan(&member)
			}
			rows.Close()
			if _, err := conn.ExecContext(ctx, fmt.Sprintf(`BEGIN DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => '%s', OPTIONS => DBMS_LOGMNR.NEW); END;`, member)); err != nil {
				t.Fatal(err)
			}
			t1 := time.Now()
			if _, err := conn.ExecContext(ctx, fmt.Sprintf(`BEGIN DBMS_LOGMNR.START_LOGMNR(STARTSCN => %d, ENDSCN => %d, OPTIONS => DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG + DBMS_LOGMNR.COMMITTED_DATA_ONLY + DBMS_LOGMNR.NO_ROWID_IN_STMT + DBMS_LOGMNR.NO_SQL_DELIMITER); END;`, from, to)); err != nil {
				t.Fatal(err)
			}
			t2 := time.Now()
			r2, err := conn.QueryContext(ctx, `SELECT COMMIT_SCN, XID, OPERATION_CODE, CSF, COMMIT_TIMESTAMP, SQL_REDO FROM V$LOGMNR_CONTENTS WHERE SEG_OWNER = :1 AND TABLE_NAME = 'NO_SUCH_TABLE' AND SRC_CON_ID = 3 AND OPERATION_CODE IN (1, 2, 3, 5) AND COMMIT_SCN > :2`, oraOwner, from)
			if err != nil {
				t.Fatal(err)
			}
			for r2.Next() {
			}
			r2.Close()
			t3 := time.Now()
			_, _ = conn.ExecContext(ctx, `BEGIN DBMS_LOGMNR.END_LOGMNR; END;`)
			t4 := time.Now()
			list, start, query, end, total = append(list, ms(t1.Sub(t0))), append(start, ms(t2.Sub(t1))), append(query, ms(t3.Sub(t2))), append(end, ms(t4.Sub(t3))), append(total, ms(t4.Sub(t0)))
			time.Sleep(100 * time.Millisecond)
		}
		med := func(x []float64) float64 { sort.Float64s(x); return x[len(x)/2] }
		t.Logf("mining cycle %s: median ms: list and add %.0f, START_LOGMNR %.0f, read %.0f, END_LOGMNR %.0f, total %.0f", label, med(list), med(start), med(query), med(end), med(total))
	}
	measure("from the last second", func() int64 {
		var n int64
		_ = conn.QueryRowContext(ctx, `SELECT CURRENT_SCN FROM V$DATABASE`).Scan(&n)
		return n - 20
	})
	measure("from the first SCN of the current log", func() int64 {
		var n int64
		_ = conn.QueryRowContext(ctx, `SELECT FIRST_CHANGE# FROM V$LOG WHERE STATUS = 'CURRENT'`).Scan(&n)
		return n
	})
	var sz int64
	var seq, cur int64
	_ = conn.QueryRowContext(ctx, `SELECT BYTES, SEQUENCE# FROM V$LOG WHERE STATUS = 'CURRENT'`).Scan(&sz, &seq)
	_ = conn.QueryRowContext(ctx, `SELECT VALUE FROM V$SYSSTAT WHERE NAME = 'redo size'`).Scan(&cur)
	t.Logf("current log: sequence %d of %d MB", seq, sz/1024/1024)
}

var _ = exec.Command
