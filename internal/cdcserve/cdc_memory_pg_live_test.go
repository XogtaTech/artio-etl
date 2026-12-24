package cdcserve

import (
	"fmt"
	"testing"
	"time"
)

func TestLiveATransactionLargerThanTheBudget(t *testing.T) {
	for _, strategy := range []string{"merge-on-read", "copy-on-write"} {
		t.Run(strategy, func(t *testing.T) {
			e := newLive(t, "cdc_oversized")
			e.create(1000)
			f := e.writeFiles(t, e.doc(replaceLoad(strategy)))
			servedOnce(t, buildBinary(t, e.dir), f, "256MiB", t.TempDir(), false) // the snapshot
			e.exec(fmt.Sprintf(`DO $$ BEGIN
				INSERT INTO %[1]s SELECT g, repeat(md5(g::text), 3), g FROM generate_series(1001, 600000) g;
				UPDATE %[1]s SET amount = -id WHERE id %% 3 = 0;
				UPDATE %[1]s SET id = id + 100000000 WHERE id %% 1000 = 1;
				DELETE FROM %[1]s WHERE id %% 10 = 0;
			END $$`, e.table))
			oversizedTx(t, f, 1000, e.lake, func() { e.waitEqual(30 * time.Second) })
		})
	}
}
