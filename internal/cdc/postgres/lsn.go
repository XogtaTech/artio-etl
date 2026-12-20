// Package postgres is the Postgres change-data-capture driver: logical
// replication over pgoutput, a snapshot taken inside the slot's own exported
// snapshot, and a standby status update to say how far the consumer has got.
package postgres

import (
	"fmt"
	"math"

	"github.com/jackc/pglogrepl"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// DriverName is the contract's source.driver.
const DriverName = "postgres"

// LSN is a Postgres log sequence number as a cdc.Offset. It serialises as
// Postgres writes it, "16/B374D848", so an offset in a table property is one
// an operator can paste into psql.
type LSN pglogrepl.LSN

// Driver implements cdc.Offset.
func (LSN) Driver() string { return DriverName }

// Payload implements cdc.Offset.
func (l LSN) Payload() string { return pglogrepl.LSN(l).String() }

// String is the full serialised form.
func (l LSN) String() string { return cdc.Format(l) }

// Compare implements cdc.Offset.
func (l LSN) Compare(o cdc.Offset) int {
	m, ok := o.(LSN)
	if !ok {
		panic(fmt.Sprintf("cdc: comparing a postgres offset with a %s offset", o.Driver()))
	}
	switch {
	case l < m:
		return -1
	case l > m:
		return 1
	}
	return 0
}

// LagUnit implements cdc.LagUnitter: bytes of WAL.
func (LSN) LagUnit() string { return cdc.LagBytes }

// Sequence implements cdc.Sequenced.
// An LSN past math.MaxInt64 (only a hand-written offset can be one; it is
// 8 EiB of WAL) saturates, so the sequence never turns negative.
func (l LSN) Sequence() int64 {
	if uint64(l) > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(l) // #nosec G115 -- l <= MaxInt64, checked on the line above
}

// Covers implements cdc.Offset.
func (l LSN) Covers(o cdc.Offset) bool { return l.Compare(o) >= 0 }

// Merge implements cdc.Offset.
func (l LSN) Merge(o cdc.Offset) cdc.Offset {
	if l.Compare(o) >= 0 {
		return l
	}
	return o
}

// ParseLSN reads Postgres's text form.
func ParseLSN(s string) (LSN, error) {
	l, err := pglogrepl.ParseLSN(s)
	if err != nil {
		return 0, cdc.Errorf(cdc.ErrBadOffset, "%q is not a Postgres LSN (expected like 16/B374D848)", s)
	}
	return LSN(l), nil
}

type driver struct{}

func (driver) Name() string { return DriverName }

func (driver) ParseOffset(payload string) (cdc.Offset, error) { return ParseLSN(payload) }

func (driver) Open(cfg cdc.Config) (cdc.Connector, error) { return open(cfg) }

func init() { cdc.Register(driver{}) }
