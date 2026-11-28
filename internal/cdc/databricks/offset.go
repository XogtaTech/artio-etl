// Package databricks is the Databricks (Delta Lake) change-data-capture
// driver. It reads a Delta table's change data feed with SQL on a SQL
// warehouse: each poll is a query, table_changes(), over the versions the table
// has gained since the last poll.
//
// # Mechanism
//
// A Delta table is a log of numbered commits (versions). With
// delta.enableChangeDataFeed = true every commit also records, for each row it
// changed, a change type: insert, update_preimage, update_postimage or delete.
// A poll reads the table's newest version (DESCRIBE HISTORY ... LIMIT 1), then
//
//	SELECT <columns>, _change_type, _commit_version, _commit_timestamp
//	FROM table_changes('catalog.schema.table', <from + 1>, <to>)
//	ORDER BY _commit_version
//
// with both bounds given as literal versions, so a poll reads a fixed range
// and a retry reads the same one. A commit version is a transaction: every row
// with one _commit_version is grouped into one transaction, so a batch never
// holds part of a commit. The pre and post images of an update are paired by
// key inside a commit.
//
// # Offsets
//
// The offset is the last Delta table version handed over: "databricks:42".
// Covers is >=. Lag is counted in versions, an order and a count of commits
// (including commits that changed no rows, such as OPTIMIZE), not bytes.
//
// # Snapshot
//
// The snapshot reads the newest version v0, then SELECT ... FROM table VERSION
// AS OF v0; the stream starts at v0 + 1. Delta versions are immutable, so the
// rows and the changes after them are the table's history with no gap and no
// overlap.
//
// # Cost and latency
//
// Delta commits are not pushed. Every poll is a query on a SQL warehouse (two
// when the table moved: the history probe and the range), and a poll wakes a
// warehouse that auto-stopped. The default poll is 10 seconds; lower it only
// knowing each poll is billed warehouse time. A change is visible no sooner than
// the commit plus up to one poll plus the query's own latency (seconds on a
// running serverless warehouse; a minute or more on a cold start).
package databricks

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// DriverName is the contract's source.driver.
const DriverName = "databricks"

// lagVersions is the lag unit: Delta table versions.
const lagVersions = "versions"

// Version is a Delta table version as a cdc.Offset. Versions start at 0, so the
// zero value is a real position (the table's creation); "no position" is a nil
// offset.
type Version int64

// Driver implements cdc.Offset.
func (Version) Driver() string { return DriverName }

// Payload implements cdc.Offset: the version in decimal.
func (v Version) Payload() string { return strconv.FormatInt(int64(v), 10) }

// String is the full serialised form.
func (v Version) String() string { return cdc.Format(v) }

// LagUnit implements cdc.LagUnitter.
func (Version) LagUnit() string { return lagVersions }

// Sequence implements cdc.Sequenced: the version, which never decreases.
func (v Version) Sequence() int64 { return int64(v) }

// Compare implements cdc.Offset.
func (v Version) Compare(o cdc.Offset) int {
	w, ok := o.(Version)
	if !ok {
		panic(fmt.Sprintf("cdc: comparing a databricks offset with a %s offset", o.Driver()))
	}
	switch {
	case v < w:
		return -1
	case v > w:
		return 1
	}
	return 0
}

// Covers implements cdc.Offset: this version has reached everything o has.
func (v Version) Covers(o cdc.Offset) bool { return v.Compare(o) >= 0 }

// Merge implements cdc.Offset.
func (v Version) Merge(o cdc.Offset) cdc.Offset {
	if v.Compare(o) >= 0 {
		return v
	}
	return o
}

// ParseVersion reads the payload form: a non-negative integer.
func ParseVersion(s string) (Version, error) {
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil || n < 0 {
		return 0, cdc.Errorf(cdc.ErrBadOffset, "%q is not a Delta table version (expected a whole number from 0, like 42)", s)
	}
	return Version(n), nil
}

type dbxDriver struct{}

func (dbxDriver) Name() string { return DriverName }

func (dbxDriver) ParseOffset(payload string) (cdc.Offset, error) { return ParseVersion(payload) }

func (dbxDriver) Open(cfg cdc.Config) (cdc.Connector, error) { return open(cfg) }

func init() { cdc.Register(dbxDriver{}) }
