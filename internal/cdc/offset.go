package cdc

import (
	"strings"
	"sync"
)

// Offset is a position in a source's change log: opaque to everything but the
// driver that made it, serialisable to a string that survives being written
// into a snapshot summary and read back by another process, and comparable by
// the driver's own rules.
//
// It is a value, not a number. Postgres's is one LSN; a Kafka connector's is a
// vector of per-partition offsets and MySQL's is a GTID set. For those there
// is no total order, only dominance, which is why the questions an engine asks
// are Covers and Merge, and Compare is for drivers whose positions are
// totally ordered.
type Offset interface {
	// Driver names the connector family the offset belongs to.
	Driver() string
	// Payload is the driver's own text form.
	Payload() string
	// Compare orders two offsets of one driver: negative, zero or positive.
	// For a vector it is dominance and meaningful only for comparable ones.
	Compare(other Offset) int
	// Covers says this offset has reached everything other has: every
	// component is at least other's. A consumer holding a committed offset
	// drops a batch the offset covers.
	Covers(other Offset) bool
	// Merge is the least offset that covers both: the per-component maximum.
	Merge(other Offset) Offset
}

// Watermark is how an offset travels in an Iceberg snapshot summary, in the
// properties the rest of the estate already reads as a source watermark
// (snook-load's LatestWatermark: newest snapshot first, value opaque). The
// column is "cdc:<driver>" and the value is the offset's Payload.
const (
	WatermarkColumnProp = "snook-load.watermark-column"
	WatermarkValueProp  = "snook-load.watermark-value"
	WatermarkPrefix     = "cdc:"
)

// WatermarkColumn is the watermark-column value for a driver.
func WatermarkColumn(driver string) string { return WatermarkPrefix + driver }

// FromWatermark reads an offset back from a watermark column and value, and
// reports false when the column is not a cdc one.
func FromWatermark(column, value string) (Offset, bool, error) {
	driver, ok := strings.CutPrefix(column, WatermarkPrefix)
	if !ok {
		return nil, false, nil
	}
	d, err := Lookup(driver)
	if err != nil {
		return nil, true, err
	}
	o, err := d.ParseOffset(value)
	return o, true, err
}

// Format is the serialised form: "<driver>:<payload>", e.g. "postgres:0/16B3748".
func Format(o Offset) string {
	if o == nil {
		return ""
	}
	return o.Driver() + ":" + o.Payload()
}

// Less orders offsets, refusing to compare across drivers.
func Less(a, b Offset) bool { return a.Compare(b) < 0 }

var (
	regMu   sync.RWMutex
	drivers = map[string]Driver{}
)

// Driver is a registered connector family.
type Driver interface {
	// Name is the contract's `driver` value.
	Name() string
	// ParseOffset reads a payload written by Offset.Payload.
	ParseOffset(payload string) (Offset, error)
	// Open prepares a connector; nothing is read until Snapshot or Stream.
	Open(cfg Config) (Connector, error)
}

// Register makes a driver available by name. Called from the driver's init.
func Register(d Driver) {
	regMu.Lock()
	defer regMu.Unlock()
	drivers[d.Name()] = d
}

// Lookup finds a registered driver.
func Lookup(name string) (Driver, error) {
	regMu.RLock()
	defer regMu.RUnlock()
	d, ok := drivers[name]
	if !ok {
		return nil, Errorf(ErrUnsupportedDriver, "%q is not a cdc driver this engine has", name)
	}
	return d, nil
}

// ParseOffset reads the serialised form back.
func ParseOffset(s string) (Offset, error) {
	name, payload, ok := strings.Cut(strings.TrimSpace(s), ":")
	if !ok || name == "" || payload == "" {
		return nil, Errorf(ErrBadOffset, "%q is not an offset; offsets read <driver>:<position>", s)
	}
	d, err := Lookup(name)
	if err != nil {
		return nil, err
	}
	return d.ParseOffset(payload)
}

// Sequenced is implemented by offsets that reduce to one number, which is what
// a target's sequence column holds.
type Sequenced interface{ Sequence() int64 }

// Caughter is implemented by a connector that can say it has received
// everything the source has to send up to some position, even when none of it
// was a change it delivers. Lag is measured from it, so an idle source with
// unrelated writes reads as caught up.
type Caughter interface{ CaughtUp() Offset }

// LagUnitter is implemented by an offset type to say what a Distance between
// two of them counts, so the metrics can print the unit beside the number.
type LagUnitter interface{ LagUnit() string }

// UnitOf is the unit a Distance over offsets like o counts: one of the Lag*
// constants, or "" for an offset that does not say.
func UnitOf(o Offset) string {
	if u, ok := o.(LagUnitter); ok {
		return u.LagUnit()
	}
	return ""
}
