package cdc

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Options are a driver's own settings for one block, as strings keyed by the
// contract's field names. The runner fills them from the block's typed fields
// (runner.cdcOptions); a driver reads the ones it has and ignores the rest.
//
// Why a map and not a struct per driver: the core, the runner and the five
// drivers then share no types beyond this one, a driver stays importable (and
// testable) without the contract package, and a new driver's option is added
// by naming it, not by growing a type every other driver is compiled against.
// The cost is that a key is a string; the Opt* constants below are the only
// spellings, the contract validates the values before the runner copies them,
// and every accessor here returns a typed CDC_OPTION_MISSING or
// CDC_OPTION_INVALID naming the driver and the option.
type Options map[string]string

// The keys. Dotted keys are the contract's nested startAt fields.
const (
	OptServerID        = "serverId"        // mysql: the replica id
	OptCaptureInstance = "captureInstance" // sqlserver: the capture instance to read
	OptPollInterval    = "pollInterval"    // sqlserver: change table poll period
	OptFullDocument    = "fullDocument"    // mongodb: updateLookup, whenAvailable, required
	OptTopic           = "topic"           // kafka: the topic
	OptFormat          = "format"          // kafka: debezium or json
	OptOnBadRecord     = "onBadRecord"     // kafka: fail or skip
	OptOnNewColumn     = "onNewColumn"     // add or ignore
	OptConsumerGroup   = "consumerGroup"   // kafka: a group to report progress to

	OptStartLSN       = "startAt.lsn"
	OptStartGTID      = "startAt.gtid"
	OptStartBinlog    = "startAt.binlog"
	OptStartPosition  = "startAt.position"
	OptStartTimestamp = "startAt.timestamp"
)

// Get is the option's value, or "".
func (o Options) Get(key string) string { return strings.TrimSpace(o[key]) }

// Has says the option was given.
func (o Options) Has(key string) bool { return o.Get(key) != "" }

// Require is the option's value, and CDC_OPTION_MISSING when it was not given.
func (o Options) Require(driver, key string) (string, error) {
	if v := o.Get(key); v != "" {
		return v, nil
	}
	return "", Errorf(ErrOptionMissing, "the %s driver needs the option %q and the document did not give it", driver, key)
}

// Oneof is the option's value, def when it was not given, and
// CDC_OPTION_INVALID when it is neither def nor one of allowed.
func (o Options) Oneof(driver, key, def string, allowed ...string) (string, error) {
	v := o.Get(key)
	if v == "" {
		return def, nil
	}
	for _, a := range allowed {
		if v == a {
			return v, nil
		}
	}
	return "", Errorf(ErrOptionInvalid, "option %q of the %s driver is %q; it is one of %s", key, driver, v, strings.Join(allowed, ", "))
}

// Uint32 is a positive integer option, or 0 when it was not given.
func (o Options) Uint32(driver, key string) (uint32, error) {
	v := o.Get(key)
	if v == "" {
		return 0, nil
	}
	n, err := strconv.ParseUint(v, 10, 32)
	if err != nil || n == 0 {
		return 0, Errorf(ErrOptionInvalid, "option %q of the %s driver is %q; it is an integer from 1 to 4294967295", key, driver, v)
	}
	return uint32(n), nil
}

// Duration is a duration option of at least min, def when it was not given.
func (o Options) Duration(driver, key string, def, min time.Duration) (time.Duration, error) {
	v := o.Get(key)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < min {
		return 0, Errorf(ErrOptionInvalid, "option %q of the %s driver is %q; it is a duration of at least %s, like \"500ms\" or \"2s\"", key, driver, v, min)
	}
	return d, nil
}

// With returns a copy with key set; for tests and for building options by hand.
func (o Options) With(key, value string) Options {
	out := make(Options, len(o)+1)
	for k, v := range o {
		out[k] = v
	}
	out[key] = value
	return out
}

// String lists the options in key order, for logs.
func (o Options) String() string {
	keys := make([]string, 0, len(o))
	for k := range o {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%s", k, o[k]))
	}
	return strings.Join(parts, " ")
}

// StartParser is implemented by a driver whose offsets a person can write in
// the document (startAt). It turns the startAt options into the driver's
// offset, or nil when the document names none.
type StartParser interface {
	StartOffset(o Options) (Offset, error)
}
