package kafka

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xogtatech/snook-etl/internal/cdc"
	"github.com/xogtatech/snook-etl/internal/frame"
)

// record is one Kafka record as the decoder sees it.
type record struct {
	partition int32
	offset    int64
	key, val  []byte
	time      time.Time
}

// Stats counts what the decoder has seen. Reported on a clean stop and kept
// for the tests; the old extract reader's dropped-message summary, for a
// stream.
type Stats struct {
	Records    int64            // records read
	Changes    int64            // changes produced
	Tombstones int64            // null-valued records, skipped by design
	Skipped    int64            // bad records passed over under onBadRecord skip
	Bad        map[string]int64 // reason -> count, for the skipped ones
	// Undeclared counts keys of a row no column is declared for (and, for
	// debezium with onNewColumn "add", that were added instead: then they are
	// not counted).
	Undeclared map[string]int64
	NewColumns []string // columns added mid-stream, in order
}

type decoder struct {
	topic  string
	format string
	skip   bool
	onNew  bool
	keys   []string
	log    *slog.Logger

	declared map[string]string

	mu     sync.RWMutex
	schema *cdc.Schema
	types  map[string]colInfo // inferred, for columns added mid-stream
	index  map[string]int     // field name -> index in the current schema

	schemas sync.Map // string(raw schema wrapper) -> *dbzSchema

	statMu sync.Mutex
	stats  Stats

	records, changes, tombstones atomic.Int64
	badLogged                    atomic.Int64
}

func newDecoder(topic string, opt options, keys []string, declared map[string]string, log *slog.Logger) (*decoder, error) {
	if len(declared) == 0 {
		return nil, cdc.Errorf(cdc.ErrNoColumns,
			"a topic cannot be introspected: declare the block's columns, each with a type, so the engine knows what to read from %q", topic)
	}
	names := make([]string, 0, len(declared))
	for n := range declared {
		names = append(names, n)
	}
	sort.Strings(names)
	fields := make([]frame.Field, 0, len(names))
	types := map[string]string{}
	for _, n := range names {
		f := frame.FieldFromContract(n, declared[n])
		switch f.Kind {
		case frame.KindList, frame.KindStruct, frame.KindMap:
			return nil, cdc.Errorf(cdc.ErrUnsupportedType, "column %q declares %s, which a kafka source does not read yet", n, declared[n])
		}
		fields = append(fields, f)
		types[n] = declared[n]
	}
	if len(keys) == 0 {
		return nil, cdc.Errorf(cdc.ErrKeyRequired, "a kafka source needs the target's merge keys to match changes to rows")
	}
	d := &decoder{
		topic: topic, format: opt.Format, skip: opt.OnBadRecord == "skip", onNew: opt.OnNewColumn != "ignore",
		keys: keys, log: log, declared: declared, types: map[string]colInfo{},
	}
	d.stats.Bad, d.stats.Undeclared = map[string]int64{}, map[string]int64{}
	d.schema = &cdc.Schema{Table: topic, Version: 1, Fields: fields, Types: types,
		Key: keys, Identity: "default", IdentityColumns: keys}
	d.reindex()
	for _, k := range keys {
		if _, ok := d.index[k]; !ok {
			return nil, cdc.Errorf(cdc.ErrKeyNotProjected, "the merge key %q is not one of the block's declared columns", k)
		}
	}
	return d, nil
}

func (d *decoder) reindex() {
	d.index = make(map[string]int, len(d.schema.Fields))
	for i, f := range d.schema.Fields {
		d.index[f.Name] = i
	}
}

func (d *decoder) current() *cdc.Schema {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.schema
}

// Stats is a copy of the counters.
func (d *decoder) Stats() Stats {
	d.statMu.Lock()
	defer d.statMu.Unlock()
	s := d.stats
	s.Bad = map[string]int64{}
	for k, v := range d.stats.Bad {
		s.Bad[k] = v
	}
	s.Undeclared = map[string]int64{}
	for k, v := range d.stats.Undeclared {
		s.Undeclared[k] = v
	}
	s.NewColumns = append([]string(nil), d.stats.NewColumns...)
	s.Records, s.Changes, s.Tombstones = d.records.Load(), d.changes.Load(), d.tombstones.Load()
	return s
}

// Summary renders what was skipped or dropped, for a log line on stop; empty
// when nothing was.
func (d *decoder) Summary() string {
	s := d.Stats()
	var parts []string
	if s.Skipped > 0 {
		parts = append(parts, fmt.Sprintf("%d bad records skipped (%s)", s.Skipped, counts(s.Bad)))
	}
	if len(s.Undeclared) > 0 {
		parts = append(parts, "keys no column is declared for were dropped: "+counts(s.Undeclared))
	}
	if len(s.NewColumns) > 0 {
		parts = append(parts, "columns added mid-stream: "+strings.Join(s.NewColumns, ", "))
	}
	return strings.Join(parts, "; ")
}

func counts(m map[string]int64) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if m[keys[i]] != m[keys[j]] {
			return m[keys[i]] > m[keys[j]]
		}
		return keys[i] < keys[j]
	})
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%s (%d)", k, m[k])
	}
	return b.String()
}

// badRecord is the one failure of a single record. Under onBadRecord skip it
// is counted and the record passed over; otherwise the stream stops with it.
func (d *decoder) badRecord(r record, reason string, a ...any) (cdc.Change, bool, error) {
	reason = fmt.Sprintf(reason, a...)
	if d.skip {
		d.statMu.Lock()
		d.stats.Skipped++
		d.stats.Bad[reasonClass(reason)]++
		n := d.stats.Skipped
		d.statMu.Unlock()
		if d.badLogged.Add(1) <= 20 || n%10000 == 0 {
			d.log.Warn("skipping a bad kafka record", "topic", d.topic, "partition", r.partition, "offset", r.offset,
				"reason", reason, "skipped", n)
		}
		return cdc.Change{}, false, nil
	}
	return cdc.Change{}, false, cdc.Errorf(cdc.ErrBadRecord,
		"topic %s partition %d offset %d: %s. The stream stops rather than guess; "+
			"set onBadRecord to \"skip\" to count such records and go on, or fix the producer",
		d.topic, r.partition, r.offset, reason)
}

// reasonClass strips the variable part of a reason so skipped records group.
func reasonClass(r string) string {
	if i := strings.IndexAny(r, ":("); i > 0 {
		r = r[:i]
	}
	return strings.TrimSpace(r)
}

// decode turns one record into at most one change. A tombstone, and a bad
// record under skip, are (zero, false, nil); a bad record otherwise is a typed
// error.
func (d *decoder) decode(r record) (cdc.Change, bool, error) {
	d.records.Add(1)
	if len(r.val) == 0 {
		// A null value: Debezium's tombstone after a delete, which exists for
		// log compaction. The delete itself was the record before it.
		d.tombstones.Add(1)
		return cdc.Change{}, false, nil
	}
	var (
		c   cdc.Change
		ok  bool
		err error
	)
	if d.format == "json" {
		c, ok, err = d.decodeJSON(r)
	} else {
		c, ok, err = d.decodeDebezium(r)
	}
	if err != nil {
		var ve *valueError
		var be *badShape
		switch {
		case asValueError(err, &ve):
			return d.badRecord(r, "%s", ve.msg)
		case asBadShape(err, &be):
			return d.badRecord(r, "%s", be.msg)
		}
		return cdc.Change{}, false, err
	}
	if ok {
		d.changes.Add(1)
	}
	return c, ok, nil
}

type badShape struct{ msg string }

func (e *badShape) Error() string { return e.msg }

func shape(format string, a ...any) error { return &badShape{fmt.Sprintf(format, a...)} }

func asValueError(err error, t **valueError) bool {
	v, ok := err.(*valueError)
	if ok {
		*t = v
	}
	return ok
}

func asBadShape(err error, t **badShape) bool {
	v, ok := err.(*badShape)
	if ok {
		*t = v
	}
	return ok
}

// --- json ---------------------------------------------------------------------

func parseObject(raw []byte) (map[string]any, error) {
	trim := bytes.TrimSpace(raw)
	if len(trim) == 0 || string(trim) == "null" {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(trim))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, shape("not valid JSON (%v)", err)
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, shape("the value is JSON but not an object")
	}
	return m, nil
}

func (d *decoder) decodeJSON(r record) (cdc.Change, bool, error) {
	obj, err := parseObject(r.val)
	if err != nil {
		return cdc.Change{}, false, err
	}
	if obj == nil {
		return cdc.Change{}, false, shape("the value is JSON null, not an object")
	}
	sch := d.current()
	row, err := d.row(obj, sch, nil)
	if err != nil {
		return cdc.Change{}, false, err
	}
	key, err := d.keyOf(row, sch, nil)
	if err != nil {
		return cdc.Change{}, false, err
	}
	ts := r.time
	if ts.IsZero() {
		ts = time.Now()
	}
	return cdc.Change{Op: cdc.Insert, Schema: sch, After: row, Key: key,
		Source: cdc.Source{Table: d.topic, CommitTime: ts, Position: recordPos(r.partition, r.offset, "")}}, true, nil
}

// row reads an object's declared columns, aligned to the schema's fields. A
// key the schema does not have is counted as undeclared.
func (d *decoder) row(obj map[string]any, sch *cdc.Schema, info map[string]colInfo) ([]frame.Value, error) {
	row := make([]frame.Value, len(sch.Fields))
	seen := 0
	for i, f := range sch.Fields {
		raw, present := obj[f.Name]
		if present {
			seen++
		}
		v, err := toValue(raw, f, info[f.Name])
		if err != nil {
			return nil, shape("column %q: %v", f.Name, err)
		}
		row[i] = v
	}
	if seen < len(obj) {
		d.countUndeclared(obj, sch)
	}
	return row, nil
}

func (d *decoder) countUndeclared(obj map[string]any, sch *cdc.Schema) {
	d.statMu.Lock()
	defer d.statMu.Unlock()
	for k := range obj {
		if sch.FieldIndex(k) < 0 {
			d.stats.Undeclared[k]++
		}
	}
}

// keyOf reads the key columns from a row. A part that is null in the row is
// taken from the record's own key, which is where a Debezium delete carries it
// under a replica identity that leaves the old row sparse.
func (d *decoder) keyOf(row []frame.Value, sch *cdc.Schema, recKey map[string]any) ([]frame.Value, error) {
	key := make([]frame.Value, len(d.keys))
	for i, k := range d.keys {
		j := sch.FieldIndex(k)
		if j < 0 {
			return nil, shape("key column %q is not declared", k)
		}
		v := row[j]
		if v.Null && recKey != nil {
			if raw, ok := recKey[k]; ok {
				kv, err := toValue(raw, sch.Fields[j], colInfo{})
				if err != nil {
					return nil, shape("key column %q: %v", k, err)
				}
				v = kv
			}
		}
		if v.Null {
			return nil, shape("the key column %q is null", k)
		}
		key[i] = v
	}
	return key, nil
}

// --- debezium -----------------------------------------------------------------

type dbzSource struct {
	TsMs      *int64          `json:"ts_ms"`
	Lsn       json.RawMessage `json:"lsn"`
	Pos       json.RawMessage `json:"pos"`
	File      json.RawMessage `json:"file"`
	TxID      json.RawMessage `json:"txId"`
	Gtid      json.RawMessage `json:"gtid"`
	Sequence  json.RawMessage `json:"sequence"`
	ChangeLsn json.RawMessage `json:"change_lsn"`
	CommitLsn json.RawMessage `json:"commit_lsn"`
	Snapshot  json.RawMessage `json:"snapshot"`
}

func (s *dbzSource) text() string {
	if s == nil {
		return ""
	}
	var b strings.Builder
	add := func(name string, v json.RawMessage) {
		t := strings.Trim(string(bytes.TrimSpace(v)), `"`)
		if t == "" || t == "null" {
			return
		}
		if b.Len() > 0 {
			b.WriteByte(';')
		}
		b.WriteString(name + "=" + t)
	}
	add("file", s.File)
	add("pos", s.Pos)
	add("lsn", s.Lsn)
	add("change_lsn", s.ChangeLsn)
	add("commit_lsn", s.CommitLsn)
	add("gtid", s.Gtid)
	add("txId", s.TxID)
	add("sequence", s.Sequence)
	return b.String()
}

type dbzEnvelope struct {
	Schema  json.RawMessage `json:"schema"`
	Payload json.RawMessage `json:"payload"`
	Before  json.RawMessage `json:"before"`
	After   json.RawMessage `json:"after"`
	Source  *dbzSource      `json:"source"`
	Op      string          `json:"op"`
	TsMs    *int64          `json:"ts_ms"`
}

type sField struct {
	Field      string            `json:"field"`
	Type       string            `json:"type"`
	Name       string            `json:"name"`
	Parameters map[string]string `json:"parameters"`
	Fields     []sField          `json:"fields"`
}

type dbzSchema struct{ cols map[string]colInfo }

func infoOf(f sField) colInfo {
	ci := colInfo{typ: f.Type, logical: f.Name}
	if s, ok := f.Parameters["scale"]; ok {
		if n, err := strconv.ParseInt(s, 10, 32); err == nil {
			ci.scale, ci.hasScale = int32(n), true
		}
	}
	if s, ok := f.Parameters["connect.decimal.precision"]; ok {
		if n, err := strconv.ParseInt(s, 10, 32); err == nil {
			ci.precision = int32(n)
		}
	}
	return ci
}

// schemaOf reads the column types out of a schema wrapper, once per distinct
// wrapper: every record of a table carries the same few kilobytes of it.
func (d *decoder) schemaOf(raw json.RawMessage) *dbzSchema {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	if v, ok := d.schemas.Load(string(raw)); ok {
		return v.(*dbzSchema)
	}
	var root sField
	out := &dbzSchema{cols: map[string]colInfo{}}
	if err := json.Unmarshal(raw, &root); err == nil {
		for _, f := range root.Fields {
			if f.Field == "after" || f.Field == "before" {
				for _, c := range f.Fields {
					out.cols[c.Field] = infoOf(c)
				}
			}
		}
	}
	d.schemas.Store(string(raw), out)
	return out
}

// recordKey reads a record's key as a map of column to value. A Debezium key
// is a JSON object of the key columns, with or without the schema wrapper; a
// single bare scalar is the value of the only key column.
func (d *decoder) recordKey(raw []byte) map[string]any {
	trim := bytes.TrimSpace(raw)
	if len(trim) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(trim))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil
	}
	if m, ok := v.(map[string]any); ok {
		if p, ok := m["payload"]; ok {
			if _, hasSchema := m["schema"]; hasSchema {
				v = p
			}
		}
	}
	switch t := v.(type) {
	case map[string]any:
		return t
	case nil:
		return nil
	default:
		if len(d.keys) == 1 {
			return map[string]any{d.keys[0]: t}
		}
	}
	return nil
}

func (d *decoder) decodeDebezium(r record) (cdc.Change, bool, error) {
	var env dbzEnvelope
	if err := json.Unmarshal(r.val, &env); err != nil {
		return cdc.Change{}, false, shape("not a Debezium envelope: invalid JSON (%v)", err)
	}
	schema := env.Schema
	if len(env.Payload) > 0 && env.Op == "" && string(env.Payload) != "null" {
		inner := dbzEnvelope{}
		if err := json.Unmarshal(env.Payload, &inner); err != nil {
			return cdc.Change{}, false, shape("not a Debezium envelope: invalid payload (%v)", err)
		}
		env = inner
	}
	if env.Op == "" {
		return cdc.Change{}, false, shape("not a Debezium envelope: it has no op")
	}
	var info map[string]colInfo
	if ds := d.schemaOf(schema); ds != nil {
		info = ds.cols
	}

	var op cdc.Op
	switch env.Op {
	case "c", "r":
		op = cdc.Insert
	case "u":
		op = cdc.Update
	case "d":
		op = cdc.Delete
	case "t":
		return cdc.Change{}, false, shape("a truncate event (op t): its order against the rows in other partitions is not defined, so it is not applied; truncate the target deliberately")
	default:
		return cdc.Change{}, false, shape("unsupported Debezium op %q (c, u, d and r are read)", env.Op)
	}

	before, err := parseObject(env.Before)
	if err != nil {
		return cdc.Change{}, false, shape("before: %v", err)
	}
	after, err := parseObject(env.After)
	if err != nil {
		return cdc.Change{}, false, shape("after: %v", err)
	}
	if op != cdc.Delete && after == nil {
		return cdc.Change{}, false, shape("op %s without an after image", env.Op)
	}
	if op == cdc.Delete && before == nil && len(r.key) == 0 {
		return cdc.Change{}, false, shape("a delete with neither a before image nor a record key")
	}

	// A column the declaration does not have: added to the stream's schema when
	// the block says onNewColumn add, which the runner carries into the target
	// as it does a column added to a Postgres table; otherwise dropped, counted.
	if d.onNew {
		if obj := after; obj != nil {
			d.evolve(obj, info)
		}
	}
	sch := d.current()

	var beforeRow, afterRow []frame.Value
	if after != nil {
		if afterRow, err = d.row(after, sch, info); err != nil {
			return cdc.Change{}, false, err
		}
	}
	if before != nil {
		if beforeRow, err = d.row(before, sch, info); err != nil {
			return cdc.Change{}, false, err
		}
	}
	var recKey map[string]any
	keyRow := afterRow
	if op == cdc.Delete {
		keyRow = beforeRow
		if keyRow == nil {
			keyRow = make([]frame.Value, len(sch.Fields))
			for i, f := range sch.Fields {
				keyRow[i] = frame.NullOf(f.Kind)
			}
		}
	}
	if len(r.key) > 0 {
		recKey = d.recordKey(r.key)
	}
	key, err := d.keyOf(keyRow, sch, recKey)
	if err != nil {
		return cdc.Change{}, false, err
	}

	ts := r.time
	switch {
	case env.Source != nil && env.Source.TsMs != nil:
		ts = time.UnixMilli(*env.Source.TsMs)
	case env.TsMs != nil:
		ts = time.UnixMilli(*env.TsMs)
	}
	if ts.IsZero() {
		ts = time.Now()
	}
	c := cdc.Change{Op: op, Schema: sch, Before: beforeRow, After: afterRow, Key: key,
		Source: cdc.Source{Table: d.topic, CommitTime: ts, Position: recordPos(r.partition, r.offset, env.Source.text())}}
	if op == cdc.Update && beforeRow != nil {
		if old, err := d.keyOf(beforeRow, sch, nil); err == nil {
			a, _ := cdc.KeySig(old)
			b, _ := cdc.KeySig(key)
			if a != b {
				c.OldKey = old
			}
		}
	}
	return c, true, nil
}

// evolve adds the columns of an after image that the schema does not have,
// as a new schema version. Safe to call from every partition's goroutine.
func (d *decoder) evolve(obj map[string]any, info map[string]colInfo) {
	d.mu.RLock()
	var fresh []string
	for k := range obj {
		if _, ok := d.index[k]; !ok {
			fresh = append(fresh, k)
		}
	}
	d.mu.RUnlock()
	if len(fresh) == 0 {
		return
	}
	sort.Strings(fresh)
	d.mu.Lock()
	defer d.mu.Unlock()
	next := *d.schema
	next.Fields = append([]frame.Field(nil), d.schema.Fields...)
	next.Types = map[string]string{}
	for k, v := range d.schema.Types {
		next.Types[k] = v
	}
	changed := false
	for _, k := range fresh {
		if _, ok := d.index[k]; ok {
			continue
		}
		t := inferType(obj[k], info[k])
		next.Fields = append(next.Fields, frame.FieldFromContract(k, t))
		next.Types[k] = t
		d.types[k] = info[k]
		changed = true
		d.statMu.Lock()
		d.stats.NewColumns = append(d.stats.NewColumns, k)
		d.statMu.Unlock()
		d.log.Warn("a column appeared in the topic's records that the block does not declare; adding it", "column", k, "type", t)
	}
	if !changed {
		return
	}
	next.Version = d.schema.Version + 1
	d.schema = &next
	d.reindex()
}
