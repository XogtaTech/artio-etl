package targets

// The sink of a change stream: what a batch of changes does to an Iceberg
// table, committed together with the position the stream has reached.
//
// Exactly-once rests on one fact: the offset is written in the same Iceberg
// commit as the rows it belongs to. Iceberg commits are atomic, so the table
// either holds a batch and its offset or holds neither, and the next start
// reads the offset from the table — not from a side file that could disagree
// with it. The source's own position (the replication slot) is moved only
// afterwards, from what the table says, so it can lag the table but never
// lead it. A crash therefore leaves the stream at or behind the table, and a
// resume from the table's offset applies each change once.
//
// The offset is recorded three ways: as the estate's own source watermark in
// every snapshot summary (artio-load.watermark-column "cdc:<driver>" and
// watermark-value the offset's payload), which is how artio-run and artio-load
// see a CDC position the way they see a SQL watermark; as a table property,
// which survives a commit that makes no snapshot and is what a restart reads;
// and under artio.cdc.<block>.offset in the summary for a reader of one table
// holding several blocks.

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/memory"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// CDCOffsetProperty is the table property (and snapshot-summary key) that
// holds a block's committed offset.
func CDCOffsetProperty(block string) string { return "artio.cdc." + block + ".offset" }

// CDCSnapshotProperty holds "in-progress" while a block's initial snapshot is
// being copied and "complete" once its offset is committed.
func CDCSnapshotProperty(block string) string { return "artio.cdc." + block + ".snapshot" }

// CDCSink merges change batches into one Iceberg table.
type CDCSink struct {
	cat   icecatalog.Catalog
	ident icetable.Identifier
	block string
	load  contract.Load
	spec  MergeSpec
	// opColumn names the column carrying each row's operation code.
	opColumn   string
	deleteCode map[string]bool
	historized bool
	soft       bool
	flag       string
	// Fields are what the table holds for a batch's rows: the projected
	// columns, less the operation column of a replace table.
	fields []frame.Field
	tbl    *icetable.Table
}

// OpenCDCSink opens the target's table, creating it from the projected fields
// when it does not exist.
//
// fields are the block's projected columns including the operation column and
// anything else the load names; the table's own shape is derived from them.
func OpenCDCSink(ctx context.Context, cat icecatalog.Catalog, t contract.Target, block string, fields []frame.Field) (*CDCSink, error) {
	ident := identifier(t.Table)
	if len(ident) < 2 {
		return nil, fmt.Errorf("INVALID_TARGET: iceberg table %q must be namespace.table", t.Table)
	}
	load := t.Load
	s := &CDCSink{cat: cat, ident: ident, block: block, load: load}
	var err error
	switch load.Mode {
	case "scd2":
		s.historized = true
		if load.EffectiveTo == "" {
			load.EffectiveTo = DefaultEffectiveTo
		}
		if load.CurrentFlag == "" {
			load.CurrentFlag = DefaultCurrentFlag
		}
		if load.DeletedFlag == "" {
			load.DeletedFlag = DefaultDeletedFlag
		}
		s.load = load
		if s.spec, err = scd2MergeSpec(load, nil); err != nil {
			return nil, err
		}
		s.opColumn = load.Deletes.OperationColumn
		s.deleteCode = codeSet(load.Deletes.Codes)
		s.fields = append([]frame.Field(nil), fields...)
		// The interval columns are part of every row the table holds.
		empty := frame.New(s.fields)
		withHist, err := withHistoryColumns(empty, load)
		if err != nil {
			return nil, err
		}
		s.fields = withHist.Fields
	case "cdc":
		if len(load.Keys) == 0 {
			return nil, fmt.Errorf("MISSING_MERGE_KEYS: a cdc load needs keys")
		}
		strategy := load.Strategy
		if strategy == "" {
			strategy = EncodingAuto
		}
		s.opColumn = load.OperationColumn
		s.deleteCode = codeSet(load.Operations.Delete)
		s.soft = load.DeleteMode == "soft"
		s.flag = load.DeletedFlag
		if s.flag == "" {
			s.flag = DefaultDeletedFlag
		}
		s.spec = MergeSpec{Keys: load.Keys, Strategy: strategy, Retention: RetainNothing, Completeness: Delta}
		for _, fl := range fields {
			if fl.Name == s.opColumn {
				continue
			}
			s.fields = append(s.fields, fl)
		}
		if s.soft {
			s.fields = append(s.fields, frame.Field{Name: s.flag, Kind: frame.KindBool})
		} else {
			s.spec.Deletes = &DeleteSpec{OperationColumn: s.opColumn, Codes: load.Operations.Delete}
			s.spec.DropOperation = true
		}
	default:
		return nil, fmt.Errorf("UNSUPPORTED_LOAD_MODE: %q is not a cdc target load", load.Mode)
	}
	if s.tbl, err = ensureTable(ctx, cat, ident, frame.New(s.fields), load); err != nil {
		return nil, err
	}
	return s, nil
}

func codeSet(codes []string) map[string]bool {
	m := make(map[string]bool, len(codes))
	for _, c := range codes {
		m[c] = true
	}
	return m
}

// Table is the table as of the last load.
func (s *CDCSink) Table() *icetable.Table { return s.tbl }

// Catalog and Identifier are where the table lives, for maintenance that
// commits to it on its own.
func (s *CDCSink) Catalog() icecatalog.Catalog     { return s.cat }
func (s *CDCSink) Identifier() icetable.Identifier { return s.ident }

// DataAndDeleteFiles are how many data files and delete files the current
// snapshot has, from its summary (no manifest is read). ok is false for a table
// with no snapshot or a summary that does not say.
func (s *CDCSink) DataAndDeleteFiles() (data, deletes int, ok bool) {
	snap := s.tbl.CurrentSnapshot()
	if snap == nil || snap.Summary == nil {
		return 0, 0, false
	}
	d, err1 := strconv.Atoi(snap.Summary.Properties["total-data-files"])
	e, err2 := strconv.Atoi(snap.Summary.Properties["total-delete-files"])
	return d, e, err1 == nil && err2 == nil
}

// Fields are the columns the table holds.
func (s *CDCSink) Fields() []frame.Field { return s.fields }

// Reload re-reads the table, which a commit by anyone, this sink included,
// has moved on from.
func (s *CDCSink) Reload(ctx context.Context) error {
	t, err := s.cat.LoadTable(ctx, s.ident)
	if err != nil {
		return fmt.Errorf("CONNECTION_UNAVAILABLE: loading %s: %v", strings.Join(s.ident, "."), err)
	}
	s.tbl = t
	return nil
}

// Offset is the position the table last committed, as written by the sink.
// The table property is read first, because every commit sets it, including
// the ones that make no snapshot; the newest snapshot's watermark is the
// fallback for a table whose properties were rewritten.
func (s *CDCSink) Offset() (cdc.Offset, bool, error) {
	if v, ok := s.tbl.Properties()[CDCOffsetProperty(s.block)]; ok {
		if v == "" {
			return nil, false, nil
		}
		o, err := cdc.ParseOffset(v)
		return o, err == nil, err
	}
	for snap := s.tbl.CurrentSnapshot(); snap != nil; {
		if snap.Summary != nil {
			if col := snap.Summary.Properties[cdc.WatermarkColumnProp]; col != "" {
				val := snap.Summary.Properties[cdc.WatermarkValueProp]
				if val == "" {
					return nil, false, nil
				}
				o, ok, err := cdc.FromWatermark(col, val)
				return o, ok && err == nil, err
			}
		}
		if snap.ParentSnapshotID == nil {
			break
		}
		snap = s.tbl.SnapshotByID(*snap.ParentSnapshotID)
	}
	return nil, false, nil
}

// props are what a commit carries for an offset ("" for none).
func (s *CDCSink) props(driver string, o cdc.Offset) (snapshot, table iceberg.Properties) {
	val, formatted := "", ""
	if o != nil {
		val, formatted = o.Payload(), cdc.Format(o)
	}
	snapshot = iceberg.Properties{
		cdc.WatermarkColumnProp:    cdc.WatermarkColumn(driver),
		cdc.WatermarkValueProp:     val,
		CDCOffsetProperty(s.block): formatted,
	}
	table = iceberg.Properties{CDCOffsetProperty(s.block): formatted}
	return
}

// SnapshotState is "", "in-progress" or "complete".
func (s *CDCSink) SnapshotState() string {
	return s.tbl.Properties()[CDCSnapshotProperty(s.block)]
}

// Empty says the table holds no rows.
func (s *CDCSink) Empty() bool {
	snap := s.tbl.CurrentSnapshot()
	if snap == nil {
		return true
	}
	if snap.Summary != nil {
		if n, ok := snap.Summary.Properties["total-records"]; ok {
			if v, err := strconv.ParseInt(n, 10, 64); err == nil && v == 0 {
				return true
			}
		}
	}
	return false
}

// Apply merges a batch's final rows and commits offset with them.
//
// f carries the projected rows, one per key, with the operation column set;
// truncated says the table was emptied before them.
func (s *CDCSink) Apply(ctx context.Context, f *frame.Frame, truncated bool, offset cdc.Offset) (*MergeResult, error) {
	return s.apply(ctx, offset, func(head *int64) (*MergeResult, error) {
		return s.applyOnce(ctx, f, truncated, offset, head)
	})
}

// ApplyStream is Apply for one transaction too large to hold: its final rows
// arrive a frame at a time, each key once, and land in the one commit with the
// offset. rows is read again when a commit is lost to another writer.
func (s *CDCSink) ApplyStream(ctx context.Context, fields []frame.Field, rows frame.Stream, truncated bool, offset cdc.Offset, budget memory.Budget) (*MergeResult, error) {
	return s.apply(ctx, offset, func(head *int64) (*MergeResult, error) {
		return s.applyStreamOnce(ctx, fields, rows, truncated, offset, budget, head)
	})
}

func (s *CDCSink) apply(ctx context.Context, offset cdc.Offset, once func(head *int64) (*MergeResult, error)) (*MergeResult, error) {
	var head int64
	for attempt := 0; ; attempt++ {
		res, err := once(&head)
		if err == nil || attempt >= commitRetries || !s.lostRace(ctx, head) {
			return res, err
		}
		// Someone else committed to the table while this batch was being
		// built, and this commit lost to it: a maintenance pass from another
		// process, or a second writer. Nothing of this batch is in the table
		// (a commit is one atomic metadata swap), so the batch is built again
		// from the table as it now is. The one case where it could already be
		// there is a commit whose reply was lost, which the offset settles.
		if o, ok, oerr := s.Offset(); oerr == nil && ok && o.Covers(offset) {
			return &MergeResult{Table: s.ident[len(s.ident)-1]}, nil
		}
	}
}

// commitRetries bounds how many times a batch is rebuilt after losing a commit
// to another writer.
const commitRetries = 8

// lostRace says whether the table's current snapshot is no longer the one an
// attempt started from.
func (s *CDCSink) lostRace(ctx context.Context, startedAt int64) bool {
	t, err := s.cat.LoadTable(ctx, s.ident)
	if err != nil {
		return false
	}
	snap := t.CurrentSnapshot()
	return snap != nil && snap.SnapshotID != startedAt
}

func (s *CDCSink) applyOnce(ctx context.Context, f *frame.Frame, truncated bool, offset cdc.Offset, head *int64) (*MergeResult, error) {
	if err := s.begin(ctx, head); err != nil {
		return nil, err
	}
	prepared, err := s.prepare(ctx, f)
	if err != nil {
		return nil, err
	}
	transient, err := s.shape(ctx, prepared.Fields)
	if err != nil {
		return nil, err
	}
	if prepared, err = alignToTable(prepared, s.tbl.Schema(), transient); err != nil {
		return nil, err
	}
	spec, err := s.specFor(truncated, offset)
	if err != nil {
		return nil, err
	}
	res, err := MergeIceberg(ctx, s.tbl, prepared, spec)
	if err != nil {
		return nil, err
	}
	return res, s.Reload(ctx)
}

func (s *CDCSink) applyStreamOnce(ctx context.Context, fields []frame.Field, rows frame.Stream, truncated bool, offset cdc.Offset, budget memory.Budget, head *int64) (*MergeResult, error) {
	if err := s.begin(ctx, head); err != nil {
		return nil, err
	}
	empty, err := s.prepare(ctx, frame.New(fields))
	if err != nil {
		return nil, err
	}
	transient, err := s.shape(ctx, empty.Fields)
	if err != nil {
		return nil, err
	}
	if empty, err = alignToTable(empty, s.tbl.Schema(), transient); err != nil {
		return nil, err
	}
	spec, err := s.specFor(truncated, offset)
	if err != nil {
		return nil, err
	}
	if !budget.Unbounded() {
		// Every file writer gathers a row group of its own, and every merge
		// worker holds a partition.
		spec.Writers = int(min(max(budget.Allocated>>30, 1), 8))
		spec.Workers = spec.Writers
	}
	res, err := MergeIcebergStream(ctx, s.tbl, func(yield func(*frame.Frame, error) bool) {
		for f, err := range rows {
			if err == nil {
				f, err = s.prepare(ctx, f)
			}
			if err == nil {
				f, err = alignToTable(f, s.tbl.Schema(), transient)
			}
			if !yield(f, err) || err != nil {
				return
			}
		}
	}, empty.Fields, spec, budget)
	if err != nil {
		return nil, err
	}
	return res, s.Reload(ctx)
}

// begin loads the table for one attempt and notes the snapshot it starts from.
func (s *CDCSink) begin(ctx context.Context, head *int64) error {
	if err := s.Reload(ctx); err != nil {
		return err
	}
	*head = 0
	if snap := s.tbl.CurrentSnapshot(); snap != nil {
		*head = snap.SnapshotID
	}
	return nil
}

// shape evolves the table to hold fields. transient names the column of them it
// does not hold, if there is one.
func (s *CDCSink) shape(ctx context.Context, fields []frame.Field) (transient string, err error) {
	// The operation column of a hard-delete table says what to do with a row
	// and is no column of the table.
	if !s.historized && !s.soft {
		transient = s.opColumn
	}
	if err := s.evolve(ctx, fields, transient); err != nil {
		return "", err
	}
	return transient, s.Reload(ctx)
}

// specFor is the merge a batch that ends at offset asks for.
func (s *CDCSink) specFor(truncated bool, offset cdc.Offset) (MergeSpec, error) {
	spec := s.spec
	spec.SnapshotProps, spec.TableProps = s.props(offset.Driver(), offset)
	spec.TruncateFirst = truncated
	if truncated && s.historized {
		return spec, cdc.Errorf(cdc.ErrTruncateUnsupported, "the source truncated %s, and a historized table has no honest reading of that: "+
			"every version would have to be closed as deleted. Use a replace (cdc) target, or truncate the target by hand and re-snapshot",
			strings.Join(s.ident, "."))
	}
	return spec, nil
}

// CommitOffset commits an offset and nothing else: a table property in a
// commit of its own, with no snapshot and no data file. It is how a stream
// that has nothing to write still records how far it has read (a driver's
// idle heartbeat).
func (s *CDCSink) CommitOffset(ctx context.Context, offset cdc.Offset) error {
	if err := s.Reload(ctx); err != nil {
		return err
	}
	_, tbl := s.props(offset.Driver(), offset)
	if err := commitProps(ctx, s.tbl, MergeSpec{TableProps: tbl}); err != nil {
		return err
	}
	return s.Reload(ctx)
}

// prepare turns a batch frame into the frame the merge takes.
func (s *CDCSink) prepare(ctx context.Context, f *frame.Frame) (*frame.Frame, error) {
	switch {
	case s.historized:
		return withHistoryColumns(f, s.load)
	case s.soft:
		return s.softDeletes(ctx, f)
	}
	return f, nil
}

// softDeletes turns a replace batch into plain upserts: a deleted key's row
// stays with the deleted flag set. The values the row had are the table's, so
// they are read back; a source whose replica identity carries only the key
// could not say them.
func (s *CDCSink) softDeletes(ctx context.Context, f *frame.Frame) (*frame.Frame, error) {
	opIdx := indexOfField(f, s.opColumn)
	if opIdx < 0 {
		return nil, fmt.Errorf("UNKNOWN_OPERATION_COLUMN: %q is not a column of the frame being merged", s.opColumn)
	}
	var fields []frame.Field
	var keep []int
	for i, fl := range f.Fields {
		if i == opIdx {
			continue
		}
		fields = append(fields, fl)
		keep = append(keep, i)
	}
	fields = append(fields, frame.Field{Name: s.flag, Kind: frame.KindBool})
	flagIdx := len(fields) - 1

	deleted := frame.New(f.Fields)
	for r := 0; r < f.NumRows(); r++ {
		if s.deleteCode[f.Col(opIdx).At(r).S] {
			if err := deleted.Append(f.Row(r)); err != nil {
				return nil, err
			}
		}
	}
	// The table's rows for the deleted keys, by key.
	type stored struct {
		names []string
		row   []frame.Value
	}
	existing := map[string]stored{}
	if deleted.NumRows() > 0 && s.tbl.CurrentSnapshot() != nil {
		filter, err := keyFilter(deleted, s.spec)
		if err != nil {
			return nil, err
		}
		err = sources.ScanTableBatches(ctx, s.tbl, filter, func(b *frame.Frame) error {
			names := b.Names()
			for r := 0; r < b.NumRows(); r++ {
				if sig, ok := rowKey(b, s.spec.Keys, r); ok {
					existing[sig] = stored{names, b.Row(r)}
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	out := frame.NewSized(fields, f.NumRows())
	for r := 0; r < f.NumRows(); r++ {
		row := make([]frame.Value, len(fields))
		for j, i := range keep {
			row[j] = f.Col(i).At(r)
		}
		isDel := s.deleteCode[f.Col(opIdx).At(r).S]
		if isDel {
			if sig, ok := rowKey(f, s.spec.Keys, r); ok {
				if old, found := existing[sig]; found {
					// What the table had wins over what the log said of the
					// old row, which under a narrow replica identity is null.
					for j := range keep {
						for k, name := range old.names {
							if name == fields[j].Name {
								row[j] = old.row[k]
							}
						}
					}
				}
			}
		}
		row[flagIdx] = frame.Bool(isDel)
		if err := out.Append(row); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// evolve adds the columns the batch has and the table lacks, as nullable
// columns, and refuses a column whose type changed.
func (s *CDCSink) evolve(ctx context.Context, fields []frame.Field, transient string) error {
	schema := s.tbl.Schema()
	var add []frame.Field
	for _, fl := range fields {
		if fl.Name == transient {
			continue
		}
		have, ok := schema.FindFieldByName(fl.Name)
		if !ok {
			add = append(add, fl)
			continue
		}
		want, err := icebergTypeOf(fl)
		if err != nil {
			return err
		}
		if !have.Type.Equals(want) {
			return cdc.Errorf(cdc.ErrTypeChanged, "column %q is %s in %s and arrives as %s; a type change is not carried through, "+
				"the stream stops so the target is not corrupted", fl.Name, have.Type, strings.Join(s.ident, "."), want)
		}
	}
	if len(add) == 0 {
		return nil
	}
	txn := s.tbl.NewTransaction()
	up := txn.UpdateSchema(true, false)
	for _, fl := range add {
		typ, err := icebergTypeOf(fl)
		if err != nil {
			return err
		}
		up.AddColumn([]string{fl.Name}, typ, "", false, nil)
	}
	if err := up.Commit(); err != nil {
		return fmt.Errorf("WRITE_FAILED: evolving %s: %v", strings.Join(s.ident, "."), err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		return fmt.Errorf("WRITE_FAILED: evolving %s: %v", strings.Join(s.ident, "."), err)
	}
	return nil
}

func icebergTypeOf(fl frame.Field) (iceberg.Type, error) {
	t, err := icetable.ArrowTypeToIceberg(arrowTypeOf(fl), true)
	if err != nil {
		return nil, fmt.Errorf("WRITE_FAILED: column %q has no Iceberg type: %v", fl.Name, err)
	}
	return t, nil
}

// alignToTable lays a frame out in the table's column order, so a column added
// to the table at the end and projected in the middle still writes by name.
// A transient column the table does not hold is kept, last, for the merge to
// read.
func alignToTable(f *frame.Frame, schema *iceberg.Schema, transient string) (*frame.Frame, error) {
	tf := schema.Fields()
	if transient == "" && len(tf) == len(f.Fields) {
		same := true
		for i := range tf {
			if tf[i].Name != f.Fields[i].Name {
				same = false
				break
			}
		}
		if same {
			return f, nil
		}
	}
	fields := make([]frame.Field, len(tf))
	src := make([]int, len(tf))
	for i, t := range tf {
		j := indexOfField(f, t.Name)
		src[i] = j
		if j >= 0 {
			fields[i] = f.Fields[j]
			continue
		}
		// A column the table has and the batch does not: null for every row.
		fl, err := fieldOfIceberg(t)
		if err != nil {
			return nil, err
		}
		fields[i] = fl
	}
	if t := indexOfField(f, transient); transient != "" && t >= 0 {
		fields = append(fields, f.Fields[t])
		src = append(src, t)
	}
	out := frame.NewSized(fields, f.NumRows())
	for r := 0; r < f.NumRows(); r++ {
		row := make([]frame.Value, len(fields))
		for i, j := range src {
			if j < 0 {
				row[i] = frame.NullOf(fields[i].Kind)
			} else {
				row[i] = f.Col(j).At(r)
			}
		}
		if err := out.Append(row); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func fieldOfIceberg(n iceberg.NestedField) (frame.Field, error) {
	at, err := icetable.TypeToArrowType(n.Type, true, true)
	if err != nil {
		return frame.Field{}, fmt.Errorf("WRITE_FAILED: column %q: %v", n.Name, err)
	}
	got, err := sources.FieldsFromArrowSchema(arrow.NewSchema([]arrow.Field{{Name: n.Name, Type: at, Nullable: true}}, nil))
	if err != nil {
		return frame.Field{}, err
	}
	return got[0], nil
}

// BeginSnapshot marks the table as being filled by a snapshot. A table that
// already holds rows from an earlier, unfinished snapshot is emptied first, in
// the same commit: those rows are older than the position the new snapshot
// will report, and a key deleted since would otherwise stay in the table
// forever.
func (s *CDCSink) BeginSnapshot(ctx context.Context, driver string) error {
	if err := s.Reload(ctx); err != nil {
		return err
	}
	txn := s.tbl.NewTransaction()
	snapProps, _ := s.props(driver, nil)
	if !s.Empty() && s.tbl.CurrentSnapshot() != nil {
		if err := txn.Delete(ctx, iceberg.AlwaysTrue{}, snapProps); err != nil {
			return fmt.Errorf("WRITE_FAILED: clearing %s: %v", strings.Join(s.ident, "."), err)
		}
	}
	// The old offset, if any, no longer describes the table.
	_, tblProps := s.props(driver, nil)
	tblProps[CDCSnapshotProperty(s.block)] = "in-progress"
	if err := txn.SetProperties(tblProps); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	return s.Reload(ctx)
}

// AppendSnapshot adds a batch of snapshot rows. The table was emptied when the
// snapshot began and a snapshot reads each key once, so this is an append, not
// a merge: nothing it writes can supersede anything.
func (s *CDCSink) AppendSnapshot(ctx context.Context, driver string, f *frame.Frame) error {
	if f.NumRows() == 0 {
		return nil
	}
	prepared := f
	var err error
	if s.historized {
		if prepared, err = withHistoryColumns(f, s.load); err != nil {
			return err
		}
	} else {
		if prepared, err = dropColumn(f, s.opColumn); err != nil {
			return err
		}
		if s.soft {
			if prepared, err = withBool(prepared, s.flag, false); err != nil {
				return err
			}
		}
	}
	if prepared, err = alignToTable(prepared, s.tbl.Schema(), ""); err != nil {
		return err
	}
	txn := s.tbl.NewTransaction()
	// An empty watermark: until the snapshot completes the table has no position.
	snapProps, _ := s.props(driver, nil)
	snapProps[CDCSnapshotProperty(s.block)] = "in-progress"
	// A batch that fits the table as it stands is written by the direct
	// writers and added by path, in the one commit that carries the props.
	if plan, ok := planFast(ctx, s.tbl, prepared.Fields); ok {
		pool := newFilePool(plan, plan.writersFor(prepared.NumRows()))
		defer pool.abort()
		for b := range frameStream(prepared, plan.rowGroup) {
			if err := pool.write(b); err != nil {
				return fmt.Errorf("WRITE_FAILED: snapshot append: %v", err)
			}
		}
		files, err := pool.finish()
		if err != nil {
			return err
		}
		if err := txn.AddDataFilesByPath(ctx, files.paths, snapProps, true); err != nil {
			plan.remove(files.paths)
			return fmt.Errorf("WRITE_FAILED: snapshot append: %v", err)
		}
		if _, err := txn.Commit(ctx); err != nil {
			plan.remove(files.paths)
			return fmt.Errorf("WRITE_FAILED: %v", err)
		}
		return s.Reload(ctx)
	}
	rdr := newFrameBatches(prepared, writeBatchRows)
	defer rdr.Release()
	if err := txn.Append(ctx, rdr, snapProps); err != nil {
		return fmt.Errorf("WRITE_FAILED: snapshot append: %v", err)
	}
	if err := rdr.Err(); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	return s.Reload(ctx)
}

// CompleteSnapshot records the position the stream starts from. Until this
// commit the table has no offset, and a restart begins the snapshot again.
func (s *CDCSink) CompleteSnapshot(ctx context.Context, offset cdc.Offset) error {
	txn := s.tbl.NewTransaction()
	_, tblProps := s.props(offset.Driver(), offset)
	tblProps[CDCSnapshotProperty(s.block)] = "complete"
	if err := txn.SetProperties(tblProps); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		return fmt.Errorf("WRITE_FAILED: %v", err)
	}
	return s.Reload(ctx)
}

func dropColumn(f *frame.Frame, name string) (*frame.Frame, error) {
	idx := indexOfField(f, name)
	if idx < 0 {
		return f, nil
	}
	var fields []frame.Field
	var keep []int
	for i, fl := range f.Fields {
		if i != idx {
			fields = append(fields, fl)
			keep = append(keep, i)
		}
	}
	out := frame.NewSized(fields, f.NumRows())
	row := make([]frame.Value, len(fields))
	for r := 0; r < f.NumRows(); r++ {
		for j, i := range keep {
			row[j] = f.Col(i).At(r)
		}
		if err := out.Append(row); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func withBool(f *frame.Frame, name string, v bool) (*frame.Frame, error) {
	fields := append(append([]frame.Field(nil), f.Fields...), frame.Field{Name: name, Kind: frame.KindBool})
	out := frame.NewSized(fields, f.NumRows())
	for r := 0; r < f.NumRows(); r++ {
		row := append(f.Row(r), frame.Bool(v))
		if err := out.Append(row); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// CDCStatus is what a table says about the stream that feeds it.
type CDCStatus struct {
	Offset     string
	Snapshot   string
	LastCommit string
	Rows       string
	Note       string
}

// ReadCDCStatus reads a block's committed offset and snapshot state from its
// target table without changing anything. A table that does not exist yet is a
// stream that has not started.
func ReadCDCStatus(ctx context.Context, cat icecatalog.Catalog, t contract.Target, block string) (*CDCStatus, error) {
	tbl, err := cat.LoadTable(ctx, identifier(t.Table))
	if err != nil {
		if isNotFound(err) {
			return &CDCStatus{Note: "the target table does not exist yet: the stream has not started"}, nil
		}
		return nil, fmt.Errorf("CONNECTION_UNAVAILABLE: loading %s: %v", t.Table, err)
	}
	s := &CDCSink{tbl: tbl, block: block}
	st := &CDCStatus{Snapshot: s.SnapshotState()}
	o, ok, err := s.Offset()
	if err != nil {
		return nil, err
	}
	if ok {
		st.Offset = cdc.Format(o)
	} else if st.Snapshot == "in-progress" {
		st.Note = "snapshot in progress: no offset until it completes"
	} else {
		st.Note = "no committed offset"
	}
	if snap := tbl.CurrentSnapshot(); snap != nil {
		st.LastCommit = time.UnixMilli(snap.TimestampMs).UTC().Format(time.RFC3339)
		if snap.Summary != nil {
			st.Rows = snap.Summary.Properties["total-records"]
		}
	}
	return st, nil
}
