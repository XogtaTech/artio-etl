package sqlserver

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// capturedCol is one column of a capture instance's change table.
type capturedCol struct {
	Name string
	ID   int // the column's id in the source table
	Type colType
}

// instanceInfo is one capture instance of the table.
type instanceInfo struct {
	Name     string
	ObjectID int64 // of the change table
	Created  time.Time
	// MinLSN is the lowest position its change table still holds:
	// sys.fn_cdc_get_min_lsn, which is NULL until the capture job has scanned
	// past the instance's start, and then cdc.change_tables.start_lsn, which is
	// set when the instance is made (and moved up by the cleanup job).
	MinLSN  LSN
	Columns []capturedCol
}

func (i *instanceInfo) has(name string) (capturedCol, bool) {
	for _, c := range i.Columns {
		if strings.EqualFold(c.Name, name) {
			return c, true
		}
	}
	return capturedCol{}, false
}

func (i *instanceInfo) maxColumnID() int {
	m := 0
	for _, c := range i.Columns {
		m = max(m, c.ID)
	}
	return m
}

// baseCol is one column of the table itself.
type baseCol struct {
	Name string
	ID   int
	Type colType
}

// agentState is what could be learned about the SQL Server Agent.
type agentState int

const (
	agentUnknown agentState = iota // not applicable (Azure SQL Database) or not visible to this login
	agentRunning
	agentStopped
)

// catalogRows is everything the prerequisite checks read, so the checks are a
// function of recorded rows and need no server to be tested.
type catalogRows struct {
	Database          string
	DBCDCEnabled      bool
	SnapshotIsolation bool
	Agent             agentState
	// CaptureJob is "" when it could not be read, "missing", "disabled" or "ok".
	CaptureJob string

	TableFound   bool
	TableTracked bool
	ObjectID     int64
	ModifyDate   time.Time
	Instances    []instanceInfo // oldest first
	Base         []baseCol
	PK           []string
	// MaxLSN is sys.fn_cdc_get_max_lsn(): zero until the capture job has scanned.
	MaxLSN LSN
}

func quoteName(s string) string { return "[" + strings.ReplaceAll(s, "]", "]]") + "]" }

func quoteLit(s string) string { return "N'" + strings.ReplaceAll(s, "'", "''") + "'" }

// enableTableSQL is the statement an operator runs to give the table a capture
// instance, spelled out so it can be pasted.
func enableTableSQL(schema, table, instance string, columns []string) string {
	s := fmt.Sprintf("EXEC sys.sp_cdc_enable_table @source_schema = %s, @source_name = %s, @role_name = NULL",
		quoteLit(schema), quoteLit(table))
	if instance != "" {
		s += ", @capture_instance = " + quoteLit(instance)
	}
	s += ", @supports_net_changes = 0"
	if len(columns) > 0 {
		s += ", @captured_column_list = " + quoteLit(strings.Join(quoteAll(columns), ", "))
	}
	return s
}

func quoteAll(in []string) []string {
	out := make([]string, len(in))
	for i, c := range in {
		out[i] = quoteName(c)
	}
	return out
}

// problem is why a capture instance cannot be used.
type problem struct {
	err *cdc.Error
}

// requirements are what the block asks of the source.
type requirements struct {
	Schema, Table string
	// Pinned is the capture instance the document names, or "".
	Pinned string
	// Keys are the target's merge keys; Declared the block's columns by name
	// (empty means the block names no columns, so every column is wanted).
	Keys     []string
	Declared map[string]string
	// Baseline are the base table's columns when the stream started, so a
	// column added since is seen even when a partial capture list explains
	// its absence from the change table.
	Baseline map[string]bool
}

func (r requirements) wants(col string) bool {
	if len(r.Declared) == 0 {
		return true
	}
	if _, ok := r.Declared[col]; ok {
		return true
	}
	for _, k := range r.Keys {
		if k == col {
			return true
		}
	}
	return false
}

func (r requirements) needed() []string {
	seen := map[string]bool{}
	var out []string
	for _, k := range r.Keys {
		if !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	var decl []string
	for c := range r.Declared {
		decl = append(decl, c)
	}
	sort.Strings(decl)
	for _, c := range decl {
		if !seen[c] && !strings.HasPrefix(c, "_cdc_") {
			seen[c] = true
			out = append(out, c)
		}
	}
	return out
}

// checkServer is the part of the prerequisites that does not depend on which
// capture instance is used: the database, the table, the agent.
func checkServer(c catalogRows, r requirements) error {
	full := r.Schema + "." + r.Table
	if !c.DBCDCEnabled {
		return cdc.Errorf(cdc.ErrNotEnabled,
			"change data capture is not enabled on database %q. As a db_owner, in that database, run: EXEC sys.sp_cdc_enable_db", c.Database)
	}
	if !c.TableFound {
		return cdc.Errorf(cdc.ErrTableNotFound, "%s does not exist in database %q", full, c.Database)
	}
	if !c.TableTracked || len(c.Instances) == 0 {
		return cdc.Errorf(cdc.ErrTableNotEnabled,
			"%s has no capture instance, so SQL Server is not recording its changes. Run: %s",
			full, enableTableSQL(r.Schema, r.Table, "", nil))
	}
	switch c.CaptureJob {
	case "missing":
		return cdc.Errorf(cdc.ErrCaptureJob,
			"the capture job cdc.%s_capture does not exist, so nothing fills the change tables. Run: EXEC sys.sp_cdc_add_job @job_type = N'capture'", c.Database)
	case "disabled":
		return cdc.Errorf(cdc.ErrCaptureJob,
			"the capture job cdc.%s_capture is disabled, so nothing fills the change tables. Run: EXEC msdb.dbo.sp_update_job @job_name = N'cdc.%s_capture', @enabled = 1", c.Database, c.Database)
	}
	if c.Agent == agentStopped {
		return cdc.Errorf(cdc.ErrAgentNotRunning,
			"SQL Server Agent is not running, so the capture job (cdc.%s_capture) that fills the change tables is not running and no change will ever arrive. "+
				"Start the 'SQL Server Agent' service; in a Linux container set MSSQL_AGENT_ENABLED=true (or run `/opt/mssql/bin/mssql-conf set sqlagent.enabled true` and restart)", c.Database)
	}
	return nil
}

// staleness compares the table with a capture instance.
type staleness struct {
	Added   []string // columns of the table the instance does not capture and was never meant to
	Dropped []string // projected columns the table no longer has
	Changed []typeChange
}

type typeChange struct {
	Column   string
	Was, Now colType
}

func (s staleness) none() bool {
	return len(s.Added) == 0 && len(s.Dropped) == 0 && len(s.Changed) == 0
}

// compare finds what ALTER TABLE did to the table that the capture instance
// does not reflect. SQL Server never changes an existing instance: a column
// added to the table stays out of its change table forever, a dropped column
// stays in it as nulls, and a changed type stays what it was.
//
// A column missing from the instance counts as added when its id is beyond
// every column the instance captured (a table's columns are numbered as they
// are added) or when it was not in the table when this stream began; a column
// missing from the middle of the instance's list was left out on purpose with
// @captured_column_list.
func compare(c catalogRows, inst *instanceInfo, r requirements) staleness {
	var s staleness
	base := map[string]baseCol{}
	for _, b := range c.Base {
		base[strings.ToLower(b.Name)] = b
	}
	top := inst.maxColumnID()
	for _, b := range c.Base {
		if _, ok := inst.has(b.Name); ok {
			continue
		}
		if b.ID > top || (r.Baseline != nil && !r.Baseline[b.Name]) {
			s.Added = append(s.Added, b.Name)
		}
	}
	for _, cc := range inst.Columns {
		b, ok := base[strings.ToLower(cc.Name)]
		if !ok {
			if r.wants(cc.Name) {
				s.Dropped = append(s.Dropped, cc.Name)
			}
			continue
		}
		if !r.wants(cc.Name) {
			continue
		}
		if b.Type.Name == "timestamp" {
			continue // fieldFor refuses it by name
		}
		if b.Type.key() != cc.Type.key() {
			s.Changed = append(s.Changed, typeChange{Column: cc.Name, Was: cc.Type, Now: b.Type})
		}
	}
	return s
}

// missingColumns are the columns the block needs that the instance does not capture.
func missingColumns(inst *instanceInfo, r requirements) []string {
	var out []string
	for _, n := range r.needed() {
		if _, ok := inst.has(n); !ok {
			out = append(out, n)
		}
	}
	return out
}

// nextInstanceName suggests a name for a second capture instance.
func nextInstanceName(c catalogRows, inst string) string {
	taken := map[string]bool{}
	for _, i := range c.Instances {
		taken[i.Name] = true
	}
	base := inst
	if k := strings.LastIndex(inst, "_v"); k > 0 {
		if _, err := fmt.Sscanf(inst[k+2:], "%d", new(int)); err == nil {
			base = inst[:k]
		}
	}
	for n := 2; ; n++ {
		name := fmt.Sprintf("%s_v%d", base, n)
		if !taken[name] {
			return name
		}
	}
}

// staleError is CDC_CAPTURE_STALE or CDC_TYPE_CHANGED for what compare found.
func staleError(c catalogRows, inst *instanceInfo, s staleness, r requirements) *cdc.Error {
	full := r.Schema + "." + r.Table
	if len(s.Changed) > 0 {
		ch := s.Changed[0]
		return cdc.Errorf(cdc.ErrTypeChanged,
			"column %q of %s changed type from %s to %s, and capture instance %s still holds %s; the stream stops here rather than write values the target's column cannot hold. "+
				"Migrate the target column, create a new capture instance (%s), then restart",
			ch.Column, full, ch.Was, ch.Now, inst.Name, ch.Was, enableTableSQL(r.Schema, r.Table, nextInstanceName(c, inst.Name), nil))
	}
	next := nextInstanceName(c, inst.Name)
	var what string
	switch {
	case len(s.Added) > 0:
		what = fmt.Sprintf("column(s) %s were added to %s after capture instance %s was created", strings.Join(s.Added, ", "), full, inst.Name)
	default:
		what = fmt.Sprintf("column(s) %s were dropped from %s but capture instance %s still captures them, as nulls", strings.Join(s.Dropped, ", "), full, inst.Name)
	}
	return cdc.Errorf(cdc.ErrCaptureStale,
		"%s. SQL Server does not carry ALTER TABLE into an existing capture instance, so the change would be lost. "+
			"Give the table a second capture instance (it may have two): %s; "+
			"the stream switches over to it on its own when it exists, and once the old one is drained drop it with: "+
			"EXEC sys.sp_cdc_disable_table @source_schema = %s, @source_name = %s, @capture_instance = %s",
		what, enableTableSQL(r.Schema, r.Table, next, nil), quoteLit(r.Schema), quoteLit(r.Table), quoteLit(inst.Name))
}

// plan picks the capture instances to read from and checks them against the
// block. The result is the instances usable for the block in the order their
// change tables begin: a stream reads each over the range of log until the
// next one starts, which is how a table moves to a new capture instance with
// no gap.
func plan(c catalogRows, r requirements) ([]instanceInfo, error) {
	if err := checkServer(c, r); err != nil {
		return nil, err
	}
	full := r.Schema + "." + r.Table
	insts := append([]instanceInfo(nil), c.Instances...)
	if r.Pinned != "" {
		var found *instanceInfo
		var names []string
		for i := range insts {
			names = append(names, insts[i].Name)
			if strings.EqualFold(insts[i].Name, r.Pinned) {
				found = &insts[i]
			}
		}
		if found == nil {
			return nil, cdc.Errorf(cdc.ErrCaptureInstance,
				"%s has no capture instance named %q (it has: %s)", full, r.Pinned, strings.Join(names, ", "))
		}
		insts = []instanceInfo{*found}
	}
	sort.SliceStable(insts, func(i, j int) bool {
		if cmp := insts[i].MinLSN.Compare(insts[j].MinLSN); cmp != 0 {
			return cmp < 0
		}
		return insts[i].Created.Before(insts[j].Created)
	})
	// The newest instance is the one the stream ends on and the one the table
	// is compared with.
	latest := &insts[len(insts)-1]
	if miss := missingColumns(latest, r); len(miss) > 0 {
		// The block may be satisfied by an older instance only if the newest
		// one is the stale one; but a newest instance that is missing the
		// block's columns is the operator's to fix.
		return nil, cdc.Errorf(cdc.ErrCaptureColumns,
			"capture instance %s of %s does not capture %s, which the block projects or the target merges on. "+
				"Create an instance that captures them: %s", latest.Name, full, strings.Join(miss, ", "),
			enableTableSQL(r.Schema, r.Table, nextInstanceName(c, latest.Name), nil))
	}
	if s := compare(c, latest, r); !s.none() {
		return nil, staleError(c, latest, s, r)
	}
	var usable []instanceInfo
	for _, in := range insts {
		in := in
		if len(missingColumns(&in, r)) == 0 {
			usable = append(usable, in)
		}
	}
	return usable, nil
}

// --- reading the catalog ----------------------------------------------------

func readCatalog(ctx context.Context, db *sql.DB, schema, table string) (catalogRows, error) {
	var c catalogRows
	var edition int
	var snap int
	err := db.QueryRowContext(ctx, `SELECT DB_NAME(), is_cdc_enabled, snapshot_isolation_state, CAST(SERVERPROPERTY('EngineEdition') AS int)
		FROM sys.databases WHERE name = DB_NAME()`).Scan(&c.Database, &c.DBCDCEnabled, &snap, &edition)
	if err != nil {
		return c, failure("reading the database's settings", err)
	}
	c.SnapshotIsolation = snap == 1
	c.Agent, c.CaptureJob = agentCheck(ctx, db, edition, c.Database)

	full := quoteName(schema) + "." + quoteName(table)
	var tracked bool
	err = db.QueryRowContext(ctx, `SELECT t.object_id, t.is_tracked_by_cdc, t.modify_date FROM sys.tables t WHERE t.object_id = OBJECT_ID(@p1)`, full). // nosemgrep: go.lang.security.audit.sqli.gosql-sqli.gosql-sqli -- parameterised: OBJECT_ID(@p1)
																				Scan(&c.ObjectID, &tracked, &c.ModifyDate)
	if err == sql.ErrNoRows {
		return c, nil
	}
	if err != nil {
		return c, failure("reading the table", err)
	}
	c.TableFound, c.TableTracked = true, tracked

	rows, err := db.QueryContext(ctx, `SELECT c.name, c.column_id, ty.name, c.max_length, c.precision, c.scale
		FROM sys.columns c JOIN sys.types ty ON ty.user_type_id = c.system_type_id
		WHERE c.object_id = @p1 ORDER BY c.column_id`, c.ObjectID)
	if err != nil {
		return c, failure("reading the table's columns", err)
	}
	for rows.Next() {
		var b baseCol
		var maxLen, prec, scale int
		if err := rows.Scan(&b.Name, &b.ID, &b.Type.Name, &maxLen, &prec, &scale); err != nil {
			rows.Close()
			return c, failure("reading the table's columns", err)
		}
		b.Type.MaxLen, b.Type.Precision, b.Type.Scale = charLen(b.Type.Name, maxLen), prec, scale
		c.Base = append(c.Base, b)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return c, failure("reading the table's columns", err)
	}

	prow, err := db.QueryContext(ctx, `SELECT col.name FROM sys.indexes i
		JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
		JOIN sys.columns col ON col.object_id = ic.object_id AND col.column_id = ic.column_id
		WHERE i.object_id = @p1 AND i.is_primary_key = 1 ORDER BY ic.key_ordinal`, c.ObjectID)
	if err != nil {
		return c, failure("reading the table's primary key", err)
	}
	for prow.Next() {
		var n string
		if err := prow.Scan(&n); err != nil {
			prow.Close()
			return c, failure("reading the table's primary key", err)
		}
		c.PK = append(c.PK, n)
	}
	prow.Close()

	if !c.DBCDCEnabled {
		return c, nil
	}
	var maxRaw []byte
	if err := db.QueryRowContext(ctx, `SELECT sys.fn_cdc_get_max_lsn()`).Scan(&maxRaw); err == nil {
		c.MaxLSN, _ = fromBytes(maxRaw)
	}
	irows, err := db.QueryContext(ctx, `SELECT ct.capture_instance, ct.object_id, ct.create_date, COALESCE(sys.fn_cdc_get_min_lsn(ct.capture_instance), ct.start_lsn)
		FROM cdc.change_tables ct WHERE ct.source_object_id = @p1 ORDER BY ct.create_date, ct.object_id`, c.ObjectID)
	if err != nil {
		return c, failure("reading the capture instances", err)
	}
	for irows.Next() {
		var in instanceInfo
		var minRaw []byte
		if err := irows.Scan(&in.Name, &in.ObjectID, &in.Created, &minRaw); err != nil {
			irows.Close()
			return c, failure("reading the capture instances", err)
		}
		in.MinLSN, _ = fromBytes(minRaw)
		c.Instances = append(c.Instances, in)
	}
	irows.Close()
	if err := irows.Err(); err != nil {
		return c, failure("reading the capture instances", err)
	}
	baseType := map[string]colType{}
	for _, b := range c.Base {
		baseType[strings.ToLower(b.Name)] = b.Type
	}
	for i := range c.Instances {
		in := &c.Instances[i]
		crows, err := db.QueryContext(ctx, `SELECT cc.column_name, cc.column_id, ty.name, col.max_length, col.precision, col.scale
			FROM cdc.captured_columns cc
			JOIN sys.columns col ON col.object_id = cc.object_id AND col.name = cc.column_name
			JOIN sys.types ty ON ty.user_type_id = col.system_type_id
			WHERE cc.object_id = @p1 ORDER BY cc.column_ordinal`, in.ObjectID)
		if err != nil {
			return c, failure("reading the capture instance's columns", err)
		}
		for crows.Next() {
			var cc capturedCol
			var maxLen, prec, scale int
			if err := crows.Scan(&cc.Name, &cc.ID, &cc.Type.Name, &maxLen, &prec, &scale); err != nil {
				crows.Close()
				return c, failure("reading the capture instance's columns", err)
			}
			cc.Type.MaxLen, cc.Type.Precision, cc.Type.Scale = charLen(cc.Type.Name, maxLen), prec, scale
			// A rowversion is kept in the change table as binary(8): the
			// table's own type is the one that says what it was.
			if bt, ok := baseType[strings.ToLower(cc.Name)]; ok && bt.Name == "timestamp" {
				cc.Type = bt
			}
			in.Columns = append(in.Columns, cc)
		}
		crows.Close()
		if err := crows.Err(); err != nil {
			return c, failure("reading the capture instance's columns", err)
		}
	}
	return c, nil
}

// charLen turns sys.columns.max_length (bytes) into characters for the
// two-byte types, and keeps -1 for max.
func charLen(typ string, maxLen int) int {
	if (typ == "nvarchar" || typ == "nchar") && maxLen > 0 {
		return maxLen / 2
	}
	return maxLen
}

// agentCheck says whether the capture job can be running. It reads what the
// login can see and answers "unknown" for the rest rather than refusing a
// stream over a permission it could not exercise.
func agentCheck(ctx context.Context, db *sql.DB, edition int, database string) (agentState, string) {
	if edition == 5 { // Azure SQL Database runs capture inside the service; there is no Agent
		return agentUnknown, ""
	}
	state := agentUnknown
	var n int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sys.dm_exec_sessions WHERE program_name LIKE N'SQLAgent%'`).Scan(&n); err == nil {
		if n > 0 {
			state = agentRunning
		} else {
			state = agentStopped
		}
	}
	job := ""
	var enabled int
	err := db.QueryRowContext(ctx, `SELECT enabled FROM msdb.dbo.sysjobs WHERE name = N'cdc.' + @p1 + N'_capture'`, database).Scan(&enabled)
	switch {
	case err == sql.ErrNoRows:
		job = "missing"
	case err == nil && enabled == 0:
		job = "disabled"
	case err == nil:
		job = "ok"
	}
	return state, job
}
