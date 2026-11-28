package oracle

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// logFile is one redo log LogMiner can be given: an archived log, or an
// online one that is not archived yet.
type logFile struct {
	Name       string `json:"name"`
	Thread     int    `json:"thread"`
	Sequence   int64  `json:"sequence"`
	FirstSCN   uint64 `json:"firstSCN"`
	NextSCN    uint64 `json:"nextSCN"` // the first SCN of the next log; huge for the current one
	Online     bool   `json:"online"`
	StatusNote string `json:"statusNote,omitempty"`
}

// currentNext is NEXT_CHANGE# of the log being written.
const currentNext = math.MaxUint64 >> 16

// planLogs picks, per redo thread, the logs that cover [from, to] and checks
// they leave no hole. A hole means a log was deleted (RMAN, a purge, a full
// recovery area): the changes in it can no longer be read, and the stream says
// so rather than skip them.
func planLogs(all []logFile, from, to uint64) ([]logFile, error) {
	byThread := map[int][]logFile{}
	for _, l := range all {
		if l.NextSCN > from && l.FirstSCN <= to {
			byThread[l.Thread] = append(byThread[l.Thread], l)
		}
	}
	threads := make([]int, 0, len(byThread))
	for t := range byThread {
		threads = append(threads, t)
	}
	sort.Ints(threads)
	var out []logFile
	for _, t := range threads {
		ls := byThread[t]
		sort.Slice(ls, func(i, j int) bool { return ls[i].Sequence < ls[j].Sequence })
		if ls[0].FirstSCN > from {
			return nil, cdc.Errorf(cdc.ErrPositionUnavailable,
				"SCN %d is before the oldest redo log still available for thread %d (sequence %d starts at SCN %d): the archived logs between were deleted. "+
					"The changes in them are gone; read the table again with snapshot \"when-needed\" or empty the target. Keep archived logs longer than the longest the stream may be down (RMAN: CONFIGURE ARCHIVELOG DELETION POLICY, or the recovery area size)",
				from, t, ls[0].Sequence, ls[0].FirstSCN)
		}
		for i := 1; i < len(ls); i++ {
			if ls[i].Sequence != ls[i-1].Sequence+1 || ls[i].FirstSCN != ls[i-1].NextSCN {
				return nil, cdc.Errorf(cdc.ErrPositionUnavailable,
					"the redo of thread %d has a hole between sequence %d (ends at SCN %d) and sequence %d (starts at SCN %d): an archived log was deleted, so the changes in it cannot be read",
					t, ls[i-1].Sequence, ls[i-1].NextSCN, ls[i].Sequence, ls[i].FirstSCN)
			}
		}
		out = append(out, ls...)
	}
	return out, nil
}

// oldestAvailable is the lowest SCN any thread's logs still hold.
func oldestAvailable(all []logFile) (uint64, bool) {
	byThread := map[int]uint64{}
	for _, l := range all {
		if cur, ok := byThread[l.Thread]; !ok || l.FirstSCN < cur {
			byThread[l.Thread] = l.FirstSCN
		}
	}
	var hi uint64
	have := false
	for _, v := range byThread {
		// Threads each hold from their own oldest; a position is readable when
		// it is at or after the newest of those starts.
		if !have || v > hi {
			hi, have = v, true
		}
	}
	return hi, have
}

// listLogs reads the logs the database has: archived ones that are still on
// disk, and online ones whose archived copy is not (an archived copy is the
// stable one: an online log is overwritten once it is archived and inactive).
func listLogs(ctx context.Context, q querier) ([]logFile, error) {
	rows, err := q.QueryContext(ctx, `
SELECT NAME, THREAD#, SEQUENCE#, FIRST_CHANGE#, NEXT_CHANGE#, 0 IS_ONLINE FROM (
  SELECT a.NAME, a.THREAD#, a.SEQUENCE#, a.FIRST_CHANGE#, a.NEXT_CHANGE#,
         ROW_NUMBER() OVER (PARTITION BY a.THREAD#, a.SEQUENCE# ORDER BY a.DEST_ID) RN
    FROM V$ARCHIVED_LOG a
   WHERE a.STATUS = 'A' AND a.NAME IS NOT NULL
     AND a.RESETLOGS_CHANGE# = (SELECT RESETLOGS_CHANGE# FROM V$DATABASE)
) WHERE RN = 1
UNION ALL
SELECT MIN(f.MEMBER), l.THREAD#, l.SEQUENCE#, l.FIRST_CHANGE#, l.NEXT_CHANGE#, 1
  FROM V$LOG l JOIN V$LOGFILE f ON f.GROUP# = l.GROUP#
 WHERE l.STATUS IN ('CURRENT', 'ACTIVE', 'INACTIVE')
   AND NOT EXISTS (SELECT 1 FROM V$ARCHIVED_LOG a
                    WHERE a.THREAD# = l.THREAD# AND a.SEQUENCE# = l.SEQUENCE# AND a.STATUS = 'A' AND a.NAME IS NOT NULL
                      AND a.RESETLOGS_CHANGE# = (SELECT RESETLOGS_CHANGE# FROM V$DATABASE))
 GROUP BY l.THREAD#, l.SEQUENCE#, l.FIRST_CHANGE#, l.NEXT_CHANGE#
 ORDER BY 2, 3`)
	if err != nil {
		return nil, fmt.Errorf("listing the redo logs: %s", oraText(err))
	}
	defer rows.Close()
	var out []logFile
	for rows.Next() {
		var l logFile
		var online int
		if err := rows.Scan(&l.Name, &l.Thread, &l.Sequence, &l.FirstSCN, &l.NextSCN, &online); err != nil {
			return nil, err
		}
		l.NextSCN = min(l.NextSCN, currentNext)
		l.Online = online == 1
		out = append(out, l)
	}
	return out, rows.Err()
}

// addLogs builds the ADD_LOGFILE block for a plan.
func addLogsBlock(ls []logFile) string {
	var b strings.Builder
	b.WriteString("BEGIN\n")
	for i, l := range ls {
		opt := "DBMS_LOGMNR.ADDFILE"
		if i == 0 {
			opt = "DBMS_LOGMNR.NEW"
		}
		fmt.Fprintf(&b, "DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => '%s', OPTIONS => %s);\n", strings.ReplaceAll(l.Name, "'", "''"), opt)
	}
	b.WriteString("END;")
	return b.String()
}
