package mysql

import (
	"math"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

// A primary-key index past math.MaxInt64 in a TABLE_MAP turned negative as
// an int, passed the bound check and indexed the names out of range. It is
// skipped now, like any other index past the columns.
func TestTableMapPrimaryKeyIndexOutOfRangeIsSkipped(t *testing.T) {
	e := &replication.TableMapEvent{
		ColumnCount: 2,
		ColumnType:  []byte{mysql.MYSQL_TYPE_LONG, mysql.MYSQL_TYPE_LONG},
		ColumnMeta:  []uint16{0, 0},
		ColumnName:  [][]byte{[]byte("id"), []byte("v")},
		PrimaryKey:  []uint64{0, math.MaxUint64, 2},
	}
	_, pk, _, err := descsFromTableMap(e, func(uint64) string { return "" }, "db.t")
	if err != nil {
		t.Fatal(err)
	}
	if len(pk) != 1 || pk[0] != "id" {
		t.Fatalf("primary key = %v, want [id]", pk)
	}
}
