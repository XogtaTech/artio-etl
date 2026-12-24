package cdcserve

import (
	"fmt"
	"testing"
	"time"
)

func TestLiveMySQLATransactionLargerThanTheBudget(t *testing.T) {
	e := newMLive(t, "cdc_my_oversized")
	e.create(1000)
	f := e.writeFiles(t, e.doc(replaceLoad("merge-on-read")))
	servedOnce(t, buildBinary(t, e.dir), f, "256MiB", t.TempDir(), false) // the snapshot
	e.exec(`SET GLOBAL cte_max_recursion_depth = 10000000`)
	t.Cleanup(func() { _, _ = e.db.Exec(`SET GLOBAL cte_max_recursion_depth = DEFAULT`) })
	e.db.SetMaxIdleConns(0) // a session that has the new depth
	tx, err := e.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`INSERT INTO %s ` + rowsSQL(1001, 600_000, "n, REPEAT(MD5(n), 3), n"),
		`UPDATE %s SET amount = -id WHERE id %% 3 = 0`,
		`UPDATE %s SET id = id + 100000000 WHERE id %% 1000 = 1`,
		`DELETE FROM %s WHERE id %% 10 = 0`,
	} {
		if _, err := tx.Exec(fmt.Sprintf(q, e.table)); err != nil { // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query, go.lang.security.audit.sqli.gosql-sqli.gosql-sqli -- test code
			t.Fatalf("%s: %v", q, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	oversizedTx(t, f, 1000, e.lake, func() { e.waitEqual(30 * time.Second) })
}
