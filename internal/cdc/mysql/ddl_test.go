package mysql

import (
	"testing"
)

func TestParseDDL(t *testing.T) {
	type want struct {
		kind    ddlKind
		table   string
		clauses []alterClause
		to      string
	}
	for _, tc := range []struct {
		q    string
		db   string
		want []want
	}{
		{"ALTER TABLE t ADD COLUMN note varchar(20) NOT NULL DEFAULT 'x'", "cdc",
			[]want{{kind: ddlAlter, table: "cdc.t", clauses: []alterClause{{Kind: clauseAdd, Col: colDesc{Name: "note", Kind: "string"}}}}}},
		{"alter table `cdc`.`t` add `a` int unsigned first, add column b decimal(10,2) after a, drop column c", "other",
			[]want{{kind: ddlAlter, table: "cdc.t", clauses: []alterClause{
				{Kind: clauseAdd, Col: colDesc{Name: "a", Kind: "int", Unsigned: true}, First: true},
				{Kind: clauseAdd, Col: colDesc{Name: "b", Kind: "decimal", Prec: 10, Scale: 2}, After: "a"},
				{Kind: clauseDrop, Old: "c"}}}}},
		{"ALTER TABLE t ADD (x bigint, y enum('a','b','it''s'))", "cdc",
			[]want{{kind: ddlAlter, table: "cdc.t", clauses: []alterClause{
				{Kind: clauseAdd, Col: colDesc{Name: "x", Kind: "bigint"}},
				{Kind: clauseAdd, Col: colDesc{Name: "y", Kind: "enum", Enum: []string{"a", "b", "it's"}}}}}}},
		{"ALTER TABLE t MODIFY COLUMN amount bigint NOT NULL, CHANGE old_name new_name text CHARACTER SET latin1, RENAME COLUMN p TO q", "cdc",
			[]want{{kind: ddlAlter, table: "cdc.t", clauses: []alterClause{
				{Kind: clauseModify, Old: "amount", Col: colDesc{Name: "amount", Kind: "bigint"}},
				{Kind: clauseChange, Old: "old_name", Col: colDesc{Name: "new_name", Kind: "string", Charset: "latin1"}},
				{Kind: clauseRenameColumn, Old: "p", Col: colDesc{Name: "q"}}}}}},
		{"ALTER TABLE t ADD INDEX idx (a, b), ADD CONSTRAINT fk FOREIGN KEY (a) REFERENCES u (id), ENGINE=InnoDB, AUTO_INCREMENT=5", "cdc",
			[]want{{kind: ddlAlter, table: "cdc.t"}}},
		{"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (a)", "cdc",
			[]want{{kind: ddlAlter, table: "cdc.t", clauses: []alterClause{{Kind: clausePrimaryKey}, {Kind: clausePrimaryKey}}}}},
		{"ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4", "cdc",
			[]want{{kind: ddlAlter, table: "cdc.t", clauses: []alterClause{{Kind: clauseConvert}}}}},
		{"ALTER TABLE t RENAME TO t2", "cdc", []want{{kind: ddlAlter, table: "cdc.t"}, {kind: ddlRenameTable, table: "cdc.t", to: "cdc.t2"}}},
		{"RENAME TABLE t TO t_old, t_new TO t", "cdc",
			[]want{{kind: ddlRenameTable, table: "cdc.t", to: "cdc.t_old"}, {kind: ddlRenameTable, table: "cdc.t_new", to: "cdc.t"}}},
		{"DROP TABLE IF EXISTS a, cdc.t", "x", []want{{kind: ddlDropTable, table: "x.a"}, {kind: ddlDropTable, table: "cdc.t"}}},
		{"DROP DATABASE IF EXISTS cdc", "x", []want{{kind: ddlDropTable, table: "cdc."}}},
		{"TRUNCATE TABLE t", "cdc", []want{{kind: ddlTruncate, table: "cdc.t"}}},
		{"truncate t", "cdc", []want{{kind: ddlTruncate, table: "cdc.t"}}},
		{"/* comment */ ALTER /*!50100 ONLINE */ TABLE t -- trailing\n ADD COLUMN z int # more", "cdc",
			[]want{{kind: ddlAlter, table: "cdc.t", clauses: []alterClause{{Kind: clauseAdd, Col: colDesc{Name: "z", Kind: "int"}}}}}},
		{"CREATE TABLE t (a int)", "cdc", nil},
		{"CREATE INDEX i ON t (a)", "cdc", nil},
		{"GRANT SELECT ON *.* TO x", "cdc", nil},
		{"ALTER TABLE t ADD COLUMN v vector(3)", "cdc", []want{{kind: ddlAlter, table: "cdc.t", clauses: []alterClause{{Kind: clauseAdd, Col: colDesc{Name: "v"}}}}}},
	} {
		got := parseDDL(tc.q, tc.db)
		if len(got) != len(tc.want) {
			t.Errorf("%q: %d actions, want %d (%+v)", tc.q, len(got), len(tc.want), got)
			continue
		}
		for i, w := range tc.want {
			g := got[i]
			if g.Kind != w.kind || g.DB+"."+g.Table != w.table || (w.to != "" && g.ToDB+"."+g.ToTable != w.to) {
				t.Errorf("%q [%d]: %+v, want %+v", tc.q, i, g, w)
				continue
			}
			if len(g.Clauses) != len(w.clauses) {
				t.Errorf("%q [%d]: %d clauses (%+v), want %d", tc.q, i, len(g.Clauses), g.Clauses, len(w.clauses))
				continue
			}
			for j, wc := range w.clauses {
				gc := g.Clauses[j]
				if gc.Kind != wc.Kind || gc.Old != wc.Old || gc.First != wc.First || gc.After != wc.After ||
					gc.Col.Name != wc.Col.Name || gc.Col.Kind != wc.Col.Kind || gc.Col.Unsigned != wc.Col.Unsigned ||
					gc.Col.Prec != wc.Col.Prec || gc.Col.Scale != wc.Col.Scale || gc.Col.Charset != wc.Col.Charset ||
					len(gc.Col.Enum) != len(wc.Col.Enum) {
					t.Errorf("%q [%d.%d]: %+v, want %+v", tc.q, i, j, gc, wc)
				}
			}
		}
	}
	// The unknown type is flagged, not guessed.
	if a := parseDDL("ALTER TABLE t ADD COLUMN v vector(3)", "cdc"); a[0].Clauses[0].Unparsed == "" {
		t.Error("an unknown type must be flagged unparsed")
	}
}

func TestParseTypeText(t *testing.T) {
	for in, want := range map[string]colDesc{
		"bigint unsigned":         {Kind: "bigint", Unsigned: true},
		"int(11)":                 {Kind: "int"},
		"decimal(10,2)":           {Kind: "decimal", Prec: 10, Scale: 2},
		"decimal(30, 5) unsigned": {Kind: "decimal", Prec: 30, Scale: 5, Unsigned: true},
		"varchar(20) character set latin1 collate x": {Kind: "string", Charset: "latin1"},
		"tinytext":               {Kind: "string"},
		"varbinary(16)":          {Kind: "binary", Charset: "binary"},
		"datetime(6)":            {Kind: "datetime"},
		"bit(12)":                {Kind: "bit", Prec: 12},
		"enum('a','b,c','d''e')": {Kind: "enum", Enum: []string{"a", "b,c", "d'e"}},
		"set('x','y')":           {Kind: "set", Enum: []string{"x", "y"}},
		"json":                   {Kind: "json"},
		"point":                  {Kind: "geometry"},
		"double":                 {Kind: "double"},
		"year(4)":                {Kind: "year"},
	} {
		got, ok := parseTypeText("c", in)
		if !ok || got.Kind != want.Kind || got.Unsigned != want.Unsigned || got.Prec != want.Prec || got.Scale != want.Scale ||
			got.Charset != want.Charset || len(got.Enum) != len(want.Enum) {
			t.Errorf("%q: %+v ok=%v, want %+v", in, got, ok, want)
			continue
		}
		for i := range want.Enum {
			if got.Enum[i] != want.Enum[i] {
				t.Errorf("%q: enum %v", in, got.Enum)
			}
		}
	}
	if _, ok := parseTypeText("c", "vector(3)"); ok {
		t.Error("vector is not read")
	}
}
