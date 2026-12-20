// Package sqlserver is the SQL Server change-data-capture driver. It reads the
// change tables SQL Server's built-in CDC fills from the transaction log,
// polling them with the cdc.fn_cdc_get_all_changes_<capture_instance> function.
//
// # Latency
//
// SQL Server does not push changes. A capture job (SQL Server Agent job
// cdc.<database>_capture) scans the log and writes the change tables; this
// driver polls the change tables. A change is therefore visible no sooner than
// the capture job's own latency (its @pollinginterval, 5 seconds by default,
// plus the time a scan takes) plus this driver's poll interval (1 second by
// default). `EXEC sys.sp_cdc_change_job @job_type = 'capture',
// @pollinginterval = 1` and a restart of the job (sys.sp_cdc_stop_job /
// sys.sp_cdc_start_job) lowers the first half; pollInterval in the document
// lowers the second. The engine's end-to-end latency is measured from the
// transaction's commit time, so it includes both.
//
// # Offsets
//
// The offset is the commit LSN (__$start_lsn) of the last transaction handed
// over, as the 10-byte value SQL Server uses, written as hex: "0x00000025000001380003". A
// batch ends on a transaction boundary, so __$seqval (the order of rows inside
// one transaction) is an ordering key and never part of the offset.
package sqlserver

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"math/big"
	"strings"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// DriverName is the contract's source.driver.
const DriverName = "sqlserver"

// LSN is a SQL Server log sequence number as a cdc.Offset: ten bytes, compared
// as a big-endian number, which is the order SQL Server itself uses. The
// zero value is "no position".
type LSN [10]byte

// LagUnit implements cdc.LagUnitter: the LSN difference as a number, an order
// and not a size.
func (LSN) LagUnit() string { return cdc.LagPositions }

// Driver implements cdc.Offset.
func (LSN) Driver() string { return DriverName }

// Payload implements cdc.Offset: 0x followed by twenty hex digits, the form
// SQL Server prints a binary(10) in, so an offset pastes into T-SQL.
func (l LSN) Payload() string { return "0x" + strings.ToUpper(hex.EncodeToString(l[:])) }

// String is the full serialised form.
func (l LSN) String() string { return cdc.Format(l) }

// IsZero says the LSN is the zero value.
func (l LSN) IsZero() bool { return l == LSN{} }

// Compare implements cdc.Offset.
func (l LSN) Compare(o cdc.Offset) int {
	m, ok := o.(LSN)
	if !ok {
		panic(fmt.Sprintf("cdc: comparing a sqlserver offset with a %s offset", o.Driver()))
	}
	return bytes.Compare(l[:], m[:])
}

// Covers implements cdc.Offset: this LSN has reached everything o has.
func (l LSN) Covers(o cdc.Offset) bool { return l.Compare(o) >= 0 }

// Merge implements cdc.Offset.
func (l LSN) Merge(o cdc.Offset) cdc.Offset {
	if l.Compare(o) >= 0 {
		return l
	}
	return o
}

// Sequence implements cdc.Sequenced. An LSN is 80 bits (a 4-byte virtual log
// file sequence number, a 4-byte log block number and a 2-byte slot) and a
// target's sequence column is 63. The three parts are packed 26/26/11 bits,
// each saturating, so the number never decreases as the LSN grows; it is for
// ordering, not for reading.
func (l LSN) Sequence() int64 {
	vlf := uint64(binary.BigEndian.Uint32(l[0:4]))
	blk := uint64(binary.BigEndian.Uint32(l[4:8]))
	slot := uint64(binary.BigEndian.Uint16(l[8:10]))
	sat := func(v uint64, bits uint) uint64 {
		if max := uint64(1)<<bits - 1; v > max {
			return max
		}
		return v
	}
	return int64(sat(vlf, 26)<<37 | sat(blk, 26)<<11 | sat(slot, 11)) // #nosec G115 -- a field the source database's protocol defines at this width (ids, offsets, typmods, SCNs below 2^63)
}

// Increment is sys.fn_cdc_increment_lsn: the next LSN.
func (l LSN) Increment() LSN {
	for i := len(l) - 1; i >= 0; i-- {
		l[i]++
		if l[i] != 0 {
			break
		}
	}
	return l
}

// Decrement is the LSN before this one, or the zero LSN. The zero LSN stays
// zero: it is what an unknown position reads as (sys.fn_cdc_get_min_lsn is NULL
// until the capture job reaches a new instance), and wrapping it to the
// highest LSN would start a stream after every change it will ever see.
func (l LSN) Decrement() LSN {
	if l.IsZero() {
		return l
	}
	for i := len(l) - 1; i >= 0; i-- {
		l[i]--
		if l[i] != 0xff {
			break
		}
	}
	return l
}

// ParseLSN reads the payload form, with or without the 0x, and a binary(10)
// as T-SQL prints it.
func ParseLSN(s string) (LSN, error) {
	var l LSN
	t := strings.TrimSpace(s)
	t = strings.TrimPrefix(strings.TrimPrefix(t, "0x"), "0X")
	if len(t) != 20 {
		return l, cdc.Errorf(cdc.ErrBadOffset, "%q is not a SQL Server LSN (expected 0x and twenty hex digits, like 0x00000025000001380003)", s)
	}
	b, err := hex.DecodeString(t)
	if err != nil {
		return l, cdc.Errorf(cdc.ErrBadOffset, "%q is not a SQL Server LSN (expected 0x and twenty hex digits, like 0x00000025000001380003)", s)
	}
	copy(l[:], b)
	return l, nil
}

// fromBytes reads the 10 bytes a binary(10) column holds.
func fromBytes(b []byte) (LSN, bool) {
	var l LSN
	if len(b) != len(l) {
		return l, false
	}
	copy(l[:], b)
	return l, true
}

// Delta is the distance from a to b in LSN units: the two read as 80-bit
// integers and subtracted, clamped to an int64. It is a number that is zero
// when caught up and grows with the log between them, NOT a count of bytes:
// SQL Server does not expose the byte size of a log range.
func Delta(a, b LSN) int64 {
	if bytes.Compare(b[:], a[:]) <= 0 {
		return 0
	}
	d := new(big.Int).Sub(new(big.Int).SetBytes(b[:]), new(big.Int).SetBytes(a[:]))
	if !d.IsInt64() {
		return math.MaxInt64
	}
	return d.Int64()
}

type driver struct{}

func (driver) Name() string { return DriverName }

func (driver) ParseOffset(payload string) (cdc.Offset, error) { return ParseLSN(payload) }

func (driver) Open(cfg cdc.Config) (cdc.Connector, error) { return open(cfg) }

func init() { cdc.Register(driver{}) }
