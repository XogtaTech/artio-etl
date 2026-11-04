package oracle

import (
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/snook-etl/internal/cdc"
)

// The statements below are LogMiner's own output (Oracle Free 23ai, mined
// with DICT_FROM_ONLINE_CATALOG, COMMITTED_DATA_ONLY, NO_ROWID_IN_STMT and
// NO_SQL_DELIMITER), recorded from a live table, plus the forms Debezium's
// parser is known to meet.

func col(a []assignment, name string) (redoValue, bool) {
	for _, x := range a {
		if x.Col == name {
			return x.Val, true
		}
	}
	return redoValue{}, false
}

func mustParse(t *testing.T, sql string) redoStmt {
	t.Helper()
	st, err := parseRedo(sql)
	if err != nil {
		t.Fatalf("%v\n%s", err, sql)
	}
	return st
}

func TestParseInsertRecorded(t *testing.T) {
	st := mustParse(t, `insert into "SNOOK"."T1"("ID","CUSTOMER","AMOUNT","D","TS","TZ","R","NV","C","F","BIG") values ('1','it''s a "test"','12.34',TO_DATE('2020-02-03 04:05:06', 'YYYY-MM-DD HH24:MI:SS'),TO_TIMESTAMP('2020-02-03 04:05:06.123456'),TO_TIMESTAMP_TZ('2020-02-03 04:05:06.123456 +05:30'),HEXTORAW('00ff10'),UNISTR('h\00E9llo w\00F6rld'),EMPTY_CLOB(),'1.5E+010','123456789012345678901234567890')`)
	if st.Op != cdc.Insert || st.Owner != "SNOOK" || st.Table != "T1" || len(st.Insert) != 11 {
		t.Fatalf("%+v", st)
	}
	check := func(name string, want redoValue) {
		t.Helper()
		got, ok := col(st.Insert, name)
		if !ok {
			t.Fatalf("no %s", name)
		}
		if got.Kind != want.Kind || got.S != want.S || string(got.B) != string(want.B) || !got.T.Equal(want.T) || got.Zoned != want.Zoned {
			t.Errorf("%s = %+v, want %+v", name, got, want)
		}
	}
	check("ID", redoValue{Kind: vString, S: "1"})
	check("CUSTOMER", redoValue{Kind: vString, S: `it's a "test"`})
	check("AMOUNT", redoValue{Kind: vString, S: "12.34"})
	check("D", redoValue{Kind: vTime, T: time.Date(2020, 2, 3, 4, 5, 6, 0, time.UTC)})
	check("TS", redoValue{Kind: vTime, T: time.Date(2020, 2, 3, 4, 5, 6, 123456000, time.UTC)})
	// 04:05:06.123456 at +05:30 is 22:35:06 the day before, UTC.
	check("TZ", redoValue{Kind: vTime, Zoned: true, T: time.Date(2020, 2, 2, 22, 35, 6, 123456000, time.UTC)})
	check("R", redoValue{Kind: vRaw, B: []byte{0x00, 0xff, 0x10}})
	check("NV", redoValue{Kind: vString, S: "héllo wörld"})
	check("C", redoValue{Kind: vLOB})
	check("F", redoValue{Kind: vString, S: "1.5E+010"})
	check("BIG", redoValue{Kind: vString, S: "123456789012345678901234567890"})
}

func TestParseUpdateWithMultilineValueAndNull(t *testing.T) {
	st := mustParse(t, "update \"SNOOK\".\"T1\" set \"CUSTOMER\" = 'x\ny', \"AMOUNT\" = NULL where \"ID\" = '1' and \"CUSTOMER\" = 'it''s a \"test\"' and \"AMOUNT\" = '12.34' and \"D\" IS NULL")
	if st.Op != cdc.Update || len(st.Set) != 2 || len(st.Where) != 4 {
		t.Fatalf("%+v", st)
	}
	if v, _ := col(st.Set, "CUSTOMER"); v.S != "x\ny" {
		t.Errorf("multi-line value = %q", v.S)
	}
	if v, _ := col(st.Set, "AMOUNT"); v.Kind != vNull {
		t.Errorf("NULL = %+v", v)
	}
	if v, ok := col(st.Where, "D"); !ok || v.Kind != vNull {
		t.Errorf("IS NULL = %+v %v", v, ok)
	}
}

func TestParseDelete(t *testing.T) {
	st := mustParse(t, `delete from "SNOOK"."T2" where "ID" = '20' and "A" = 'final' and "B" IS NULL and "C" IS NULL`)
	if st.Op != cdc.Delete || len(st.Where) != 4 || len(st.Set) != 0 {
		t.Fatalf("%+v", st)
	}
}

func TestParseCasesAndEdges(t *testing.T) {
	for name, tc := range map[string]struct {
		sql   string
		check func(t *testing.T, st redoStmt)
	}{
		"upper case keywords and a trailing semicolon": {
			`INSERT INTO "S"."T"("A") VALUES ('x');`,
			func(t *testing.T, st redoStmt) {
				if v, _ := col(st.Insert, "A"); v.S != "x" {
					t.Error(v)
				}
			},
		},
		"rowid conditions are dropped": {
			`delete from "S"."T" where "A" = '1' and ROWID = 'AAAWbdAAFAAAACLAAA'`,
			func(t *testing.T, st redoStmt) {
				if len(st.Where) != 1 {
					t.Errorf("%+v", st.Where)
				}
			},
		},
		"a quote inside a quoted identifier": {
			`insert into "S"."T"("A""B") values ('1')`,
			func(t *testing.T, st redoStmt) {
				if st.Insert[0].Col != `A"B` {
					t.Error(st.Insert[0].Col)
				}
			},
		},
		"concatenated strings and unistr": {
			`insert into "S"."T"("A") values ('abc'||UNISTR('\00e9')||'def')`,
			func(t *testing.T, st redoStmt) {
				if v, _ := col(st.Insert, "A"); v.S != "abcédef" {
					t.Error(v.S)
				}
			},
		},
		"chr in a concatenation": {
			`insert into "S"."T"("A") values ('a'||CHR(10)||'b')`,
			func(t *testing.T, st redoStmt) {
				if v, _ := col(st.Insert, "A"); v.S != "a\nb" {
					t.Errorf("%q", v.S)
				}
			},
		},
		"surrogate pair and an escaped backslash": {
			`insert into "S"."T"("A") values (UNISTR('\D83D\DE00 emoji \005C back'))`,
			func(t *testing.T, st redoStmt) {
				if v, _ := col(st.Insert, "A"); v.S != `😀 emoji \ back` {
					t.Error(v.S)
				}
			},
		},
		"literal backslash pair in unistr": {
			`insert into "S"."T"("A") values (UNISTR('a\\b'))`,
			func(t *testing.T, st redoStmt) {
				if v, _ := col(st.Insert, "A"); v.S != `a\b` {
					t.Error(v.S)
				}
			},
		},
		"bare numbers": {
			`insert into "S"."T"("A","B","C") values (1,-2.5,.5E-3)`,
			func(t *testing.T, st redoStmt) {
				for i, w := range []string{"1", "-2.5", ".5E-3"} {
					if st.Insert[i].Val.S != w {
						t.Errorf("%d: %q", i, st.Insert[i].Val.S)
					}
				}
			},
		},
		"empty raw and empty string": {
			`insert into "S"."T"("A","B") values (HEXTORAW(''),'')`,
			func(t *testing.T, st redoStmt) {
				if v, _ := col(st.Insert, "A"); v.Kind != vRaw || len(v.B) != 0 {
					t.Error(v)
				}
				if v, _ := col(st.Insert, "B"); v.Kind != vString || v.S != "" {
					t.Error(v)
				}
			},
		},
		"words that look like sql inside a string": {
			`update "S"."T" set "A" = 'x where "B" = ''y'' and z' where "A" = 'a where b'`,
			func(t *testing.T, st redoStmt) {
				if v, _ := col(st.Set, "A"); v.S != `x where "B" = 'y' and z` {
					t.Error(v.S)
				}
				if v, _ := col(st.Where, "A"); v.S != "a where b" {
					t.Error(v.S)
				}
			},
		},
		"timestamp without fraction and with a region": {
			`insert into "S"."T"("A","B") values (TO_TIMESTAMP('2021-12-31 23:59:59'),TO_TIMESTAMP_TZ('2021-07-01 12:00:00.5 Europe/Paris'))`,
			func(t *testing.T, st redoStmt) {
				a, _ := col(st.Insert, "A")
				if !a.T.Equal(time.Date(2021, 12, 31, 23, 59, 59, 0, time.UTC)) {
					t.Error(a.T)
				}
				b, _ := col(st.Insert, "B")
				if !b.T.Equal(time.Date(2021, 7, 1, 10, 0, 0, 500000000, time.UTC)) || !b.Zoned {
					t.Error(b.T)
				}
			},
		},
		"intervals are kept as text": {
			`insert into "S"."T"("A","B") values (TO_YMINTERVAL('+01-02'),TO_DSINTERVAL('+000000001 02:03:04.000000'))`,
			func(t *testing.T, st redoStmt) {
				if v, _ := col(st.Insert, "A"); v.Kind != vOther || v.S != "+01-02" {
					t.Error(v)
				}
			},
		},
		"an update with no where clause": {
			`update "S"."T" set "A" = '1'`,
			func(t *testing.T, st redoStmt) {
				if len(st.Where) != 0 || len(st.Set) != 1 {
					t.Error(st)
				}
			},
		},
		"unquoted names": {
			`delete from S.T where A = '1'`,
			func(t *testing.T, st redoStmt) {
				if st.Owner != "S" || st.Table != "T" || st.Where[0].Col != "A" {
					t.Error(st)
				}
			},
		},
		"positional columns after an alter": {
			`insert into "SNOOK"."T1"("COL 1","COL 2","COL 12") values (HEXTORAW('c103'),HEXTORAW('6265666f72652064646c'),NULL)`,
			func(t *testing.T, st redoStmt) {
				if st.Insert[0].ColNo != 1 || st.Insert[2].ColNo != 12 || st.Insert[0].Val.Kind != vRaw {
					t.Errorf("%+v", st.Insert)
				}
			},
		},
		"boolean literals": {
			`insert into "S"."T"("A","B") values (TRUE,FALSE)`,
			func(t *testing.T, st redoStmt) {
				if st.Insert[0].Val.S != "true" || st.Insert[1].Val.S != "false" {
					t.Error(st.Insert)
				}
			},
		},
	} {
		t.Run(name, func(t *testing.T) { tc.check(t, mustParse(t, tc.sql)) })
	}
}

func TestParseRefusesWhatItCannotRead(t *testing.T) {
	for name, sql := range map[string]string{
		"empty":                 ``,
		"unsupported":           `Unsupported`,
		"a select":              `select 1 from dual`,
		"truncated insert":      `insert into "S"."T"("A") values ('x`,
		"fewer values":          `insert into "S"."T"("A","B") values ('x')`,
		"unknown function body": `insert into "S"."T"("A") values (TO_DATE('nonsense','YYYY-MM-DD HH24:MI:SS'))`,
		"a different format":    `insert into "S"."T"("A") values (TO_DATE('01-JAN-20','DD-MON-RR'))`,
		"junk after":            `delete from "S"."T" where "A" = '1' garbage`,
		"is not null":           `delete from "S"."T" where "A" IS NOT NULL`,
		"bad hex":               `insert into "S"."T"("A") values (HEXTORAW('zz'))`,
		"bad unistr":            `insert into "S"."T"("A") values (UNISTR('\00'))`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := parseRedo(sql); err == nil {
				t.Fatal("parsed")
			} else if !cdc.IsFatal(err) {
				t.Errorf("not typed: %v", err)
			}
		})
	}
}

// An error never carries the statement: it holds a person's data.
func TestParseErrorsDoNotQuoteTheStatement(t *testing.T) {
	_, err := parseRedo(`insert into "S"."T"("A") values ('secret-value' garbage`)
	if err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("%v", err)
	}
}

func TestParseOraTime(t *testing.T) {
	for in, want := range map[string]time.Time{
		"2020-02-03 04:05:06":              time.Date(2020, 2, 3, 4, 5, 6, 0, time.UTC),
		"2020-02-03 04:05:06.123456789":    time.Date(2020, 2, 3, 4, 5, 6, 123456789, time.UTC),
		"2020-02-03":                       time.Date(2020, 2, 3, 0, 0, 0, 0, time.UTC),
		"2020-02-03 04:05:06 -08:00":       time.Date(2020, 2, 3, 12, 5, 6, 0, time.UTC),
		"2020-02-03 04:05:06.5 +00:00":     time.Date(2020, 2, 3, 4, 5, 6, 500000000, time.UTC),
		"2020-02-03 04:05:06.5 UTC":        time.Date(2020, 2, 3, 4, 5, 6, 500000000, time.UTC),
		"2020-02-03 04:05:06 US/Pacific":   time.Date(2020, 2, 3, 12, 5, 6, 0, time.UTC),
		"0001-01-01 00:00:00":              time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
		"9999-12-31 23:59:59.999999999":    time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC),
		" 2020-02-03 04:05:06 ":            time.Date(2020, 2, 3, 4, 5, 6, 0, time.UTC),
		"2020-02-03 04:05:06.123456 +5:30": time.Date(2020, 2, 2, 22, 35, 6, 123456000, time.UTC),
		"2000-01-01 05:00:00.":             time.Date(2000, 1, 1, 5, 0, 0, 0, time.UTC), // a zero fraction, as LogMiner prints it for a LOCAL TIME ZONE column
		"0050-01-01 00:00:00.":             time.Date(50, 1, 1, 0, 0, 0, 0, time.UTC),
	} {
		got, _, err := parseOraTime(in)
		if err != nil || !got.Equal(want) {
			t.Errorf("%q = %v %v, want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"", "x", "2020-13-01", "2020-02-03 25:00:00x", "03-FEB-20", "2020-02-03 04:05:06 Nowhere/Land"} {
		if _, _, err := parseOraTime(in); err == nil {
			t.Errorf("%q parsed", in)
		}
	}
}
