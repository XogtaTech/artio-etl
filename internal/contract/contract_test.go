package contract

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

const validDoc = `{
	"version": "1.0",
	"pipeline": {
		"name": "p",
		"blocks": [{
			"name": "b", 
			"source": {"kind": "jdbc", "connection": "pg", "mode": "table", "table": "t"},
			"columns": [{"name": "id", "type": "int"}]
		}],
		"targets": [{"block": "b", "load": {"mode": "append"}}]
	}
}`

func parse(t *testing.T, raw string) error {
	t.Helper()
	_, err := Parse([]byte(raw))
	return err
}

// A spec declaring a policy or a destination the engine cannot honour is
// refused at parse time with a pointer to it, rather than falling into a
// default branch that quietly drops rows.
func TestAnInvalidQualitySpecIsRefusedAtParseTime(t *testing.T) {
	badPolicy := strings.Replace(validDoc,
		`{"block": "b", "load": {"mode": "append"}}`,
		`{"block": "b", "load": {"mode": "append"}, "quality": {"onFailure": "drop", "deadLetter": {"table": "dl"}}}`, 1)
	err := parse(t, badPolicy)
	if err == nil || !strings.Contains(err.Error(), "QUALITY_INVALID") {
		t.Fatalf("an unknown on-failure policy parsed: %v", err)
	}
	if !strings.Contains(err.Error(), "/pipeline/targets/0/quality") {
		t.Errorf("error does not name the offending spec: %v", err)
	}

	noTable := strings.Replace(validDoc,
		`{"block": "b", "load": {"mode": "append"}}`,
		`{"block": "b", "load": {"mode": "append"}, "quality": {"onFailure": "quarantine"}}`, 1)
	if err := parse(t, noTable); err == nil || !strings.Contains(err.Error(), "QUALITY_INVALID") {
		t.Fatalf("a quarantine policy without a dead-letter table parsed: %v", err)
	}

	blockSpec := strings.Replace(validDoc,
		`"columns": [{"name": "id", "type": "int"}]`,
		`"columns": [{"name": "id", "type": "int"}], "quality": {"onFailure": "nope", "deadLetter": {"table": "dl"}}`, 1)
	if err := parse(t, blockSpec); err == nil || !strings.Contains(err.Error(), "/blocks/0/quality") {
		t.Fatalf("a block's invalid quality spec parsed: %v", err)
	}
}

// A limit reads a positive number of rows; zero reads nothing and is a
// declaration mistake rather than an instruction.
func TestBlockLimitMustBePositive(t *testing.T) {
	at17 := strings.Replace(validDoc, `"version": "1.0"`, `"version": "1.7"`, 1)
	for _, lim := range []string{"0", "-1"} {
		raw := strings.Replace(at17,
			`"columns": [{"name": "id", "type": "int"}]`,
			`"columns": [{"name": "id", "type": "int"}], "limit": `+lim, 1)
		if _, err := Parse([]byte(raw)); err == nil {
			t.Errorf("limit %s was accepted", lim)
		} else if !strings.Contains(err.Error(), "INVALID_LIMIT") {
			t.Errorf("limit %s: %v, want INVALID_LIMIT", lim, err)
		}
	}
	raw := strings.Replace(at17,
		`"columns": [{"name": "id", "type": "int"}]`,
		`"columns": [{"name": "id", "type": "int"}], "limit": 10`, 1)
	d, err := Parse([]byte(raw))
	if err != nil {
		t.Fatalf("limit 10 was refused: %v", err)
	}
	if d.Pipeline.Blocks[0].Limit == nil || *d.Pipeline.Blocks[0].Limit != 10 {
		t.Errorf("limit did not parse onto the block: %v", d.Pipeline.Blocks[0].Limit)
	}
}

// A feature carries the version that introduced it, because an engine that
// predates the field would not refuse it — it would read the whole table and
// answer a number nobody asked for.
func TestNewFeaturesDeclareTheVersionThatIntroducedThem(t *testing.T) {
	withLimit := strings.Replace(validDoc,
		`"columns": [{"name": "id", "type": "int"}]`,
		`"columns": [{"name": "id", "type": "int"}], "limit": 10`, 1)
	if _, err := Parse([]byte(withLimit)); err == nil {
		t.Error("a 1.0 document carrying a limit was accepted")
	} else if !strings.Contains(err.Error(), "UNDECLARED_FEATURE") {
		t.Errorf("%v, want UNDECLARED_FEATURE", err)
	}
}

// Asking a window block to keep its input order needs 1.11: an engine that
// predates the field would hand the rows on in whatever order it likes.
func TestPreserveOrderNeedsVersion111(t *testing.T) {
	with := func(version, field string) string {
		raw := strings.Replace(validDoc, `"version": "1.0"`, `"version": "`+version+`"`, 1)
		return strings.Replace(raw,
			`"columns": [{"name": "id", "type": "int"}]`,
			`"columns": [{"name": "id", "type": "int"}]`+field, 1)
	}
	d, err := Parse([]byte(with("1.11", `, "preserveOrder": true`)))
	if err != nil {
		t.Fatalf("preserveOrder at 1.11 was refused: %v", err)
	}
	if !d.Pipeline.Blocks[0].PreserveOrder {
		t.Error("preserveOrder did not parse onto the block")
	}
	_, err = Parse([]byte(with("1.10", `, "preserveOrder": true`)))
	if err == nil || !strings.Contains(err.Error(), "UNDECLARED_FEATURE") ||
		!strings.Contains(err.Error(), "/blocks/0/preserveOrder") || !strings.Contains(err.Error(), "1.11") {
		t.Errorf("preserveOrder at 1.10: %v, want UNDECLARED_FEATURE at the field naming 1.11", err)
	}
	// Saying false is saying nothing, at any version; and so is leaving it out.
	for _, field := range []string{`, "preserveOrder": false`, ``} {
		d, err := Parse([]byte(with("1.0", field)))
		if err != nil {
			t.Fatalf("a 1.0 document with %q: %v", field, err)
		}
		if d.Pipeline.Blocks[0].PreserveOrder {
			t.Errorf("%q parsed as true", field)
		}
	}
}

// The ladder is read in full. Iceberg sources need 1.5, and refusing that
// version made every Iceberg pipeline unrunnable here even though the engine
// reads them; what it cannot honour is refused by name instead.
func TestEveryDeclaredContractVersionIsRead(t *testing.T) {
	for _, v := range []string{"1.0", "1.1", "1.2", "1.3", "1.4", "1.5", "1.6", "1.7", "1.8", "1.9"} {
		raw := strings.Replace(validDoc, `"version": "1.0"`, `"version": "`+v+`"`, 1)
		if _, err := Parse([]byte(raw)); err != nil {
			t.Errorf("version %s was refused: %v", v, err)
		}
	}
	raw := strings.Replace(validDoc, `"version": "1.0"`, `"version": "2.0"`, 1)
	if _, err := Parse([]byte(raw)); err == nil {
		t.Error("an undefined version was accepted")
	}
}

// The other half of 1.7. Tested rather than assumed to behave like the limit
// gate: an engine that predates aggregate arguments would ignore a percentage
// and answer a different percentile, silently.
func TestAggregateArgumentsNeedTheVersionToo(t *testing.T) {
	build := func(version string) *Document {
		return &Document{
			Version: version,
			Pipeline: Pipeline{
				Name: "p",
				Blocks: []Block{{
					Name:    "b",
					Source:  Source{Kind: "jdbc", Connection: "pg", Mode: "table", Table: "t"},
					Columns: []Column{{Name: "amt", Type: "int"}},
				}},
				Joins: []Join{{
					Name: "j", Type: "passthrough", Left: "b",
					Filters: []string{"amt > 0"},
					GroupBy: []string{"amt"},
					Aggregates: []Aggregate{{
						Column: "amt", Fn: "percentile_approx", Alias: "p50",
						Args: []Arg{{Kind: "literal", Value: 0.5}},
					}},
				}},
				Targets: []Target{{Block: "j", Load: Load{Mode: "append"}}},
			},
		}
	}
	if err := build("1.4").Validate(); err == nil {
		t.Error("a 1.4 document carrying aggregate arguments was accepted")
	} else if !strings.Contains(err.Error(), "UNDECLARED_FEATURE") {
		t.Errorf("%v, want UNDECLARED_FEATURE", err)
	}
	if err := build("1.7").Validate(); err != nil {
		t.Errorf("a 1.7 document carrying aggregate arguments was refused: %v", err)
	}
}

// DISTINCT and WITHIN GROUP change what an aggregate means, so an engine that
// predates them would answer a different number. They need 1.7, like the
// aggregate arguments, and round-trip through the document.
func TestDistinctAndWithinGroupNeedTheVersionAndRoundTrip(t *testing.T) {
	build := func(version string, a Aggregate) *Document {
		return &Document{
			Version: version,
			Pipeline: Pipeline{
				Name: "p",
				Blocks: []Block{{
					Name:    "b",
					Source:  Source{Kind: "jdbc", Connection: "pg", Mode: "table", Table: "t"},
					Columns: []Column{{Name: "amt", Type: "int"}},
				}},
				Joins: []Join{{
					Name: "j", Type: "passthrough", Left: "b",
					Filters: []string{"amt > 0"},
					GroupBy: []string{"amt"}, Aggregates: []Aggregate{a},
				}},
				Targets: []Target{{Block: "j", Load: Load{Mode: "append"}}},
			},
		}
	}
	for _, a := range []Aggregate{
		{Column: "amt", Fn: "count", Distinct: true},
		{Column: "amt", Fn: "listagg", WithinGroup: []string{"amt"}},
	} {
		if err := build("1.4", a).Validate(); err == nil || !strings.Contains(err.Error(), "UNDECLARED_FEATURE") {
			t.Errorf("a 1.4 document carrying %+v: %v, want UNDECLARED_FEATURE", a, err)
		}
		if err := build("1.7", a).Validate(); err != nil {
			t.Errorf("a 1.7 document carrying %+v was refused: %v", a, err)
		}
	}
	raw, err := json.Marshal(Aggregate{Column: "amt", Fn: "count", Distinct: true})
	if err != nil || !strings.Contains(string(raw), `"distinct":true`) {
		t.Errorf("marshalled %s (%v), want a distinct flag", raw, err)
	}
	var back Aggregate
	if err := json.Unmarshal(raw, &back); err != nil || !back.Distinct {
		t.Errorf("round trip lost the flag: %+v %v", back, err)
	}
	if raw, _ := json.Marshal(Aggregate{Column: "amt", Fn: "count"}); strings.Contains(string(raw), "distinct") {
		t.Errorf("an unset flag was written out: %s", raw)
	}
}

// A generator block: one explode over a projected array column.
func generatorDoc(version, generator string) string {
	return `{
	"version": "` + version + `",
	"pipeline": {
		"name": "p",
		"blocks": [{
			"name": "b",
			"source": {"kind": "iceberg", "catalog": "c", "table": "t"},
			"columns": [{"name": "id", "type": "bigint", "keep": true},
			            {"name": "tags", "type": "array<string>", "keep": true, "alias": "t"}],
			"generator": ` + generator + `
		}],
		"targets": [{"block": "b", "load": {"mode": "append"}}]
	}
}`
}

func TestAGeneratorParsesAndRoundTrips(t *testing.T) {
	doc, err := Parse([]byte(generatorDoc("1.7",
		`{"fn": "posexplode_outer", "column": "t", "as": ["i", "tag"], "dropInput": true}`)))
	if err != nil {
		t.Fatal(err)
	}
	g := doc.Pipeline.Blocks[0].Generator
	if g == nil || g.Fn != "posexplode_outer" || g.Column != "t" || !g.DropInput || !g.Outer() ||
		len(g.As) != 2 || g.As[1] != "tag" {
		t.Fatalf("parsed %+v", g)
	}
	out, _ := json.Marshal(doc)
	if _, err := Parse(out); err != nil {
		t.Errorf("a parsed generator did not survive a round trip: %v", err)
	}
	for _, fn := range []string{"explode", "posexplode", "inline"} {
		d, err := Parse([]byte(generatorDoc("1.7", `{"fn": "`+fn+`", "column": "t"}`)))
		if err != nil || d.Pipeline.Blocks[0].Generator.Outer() {
			t.Errorf("%s: %v", fn, err)
		}
	}
}

func TestAGeneratorIsRefusedWhereTheContractCannotHonourIt(t *testing.T) {
	cases := []struct{ name, version, generator, want string }{
		{"an older version", "1.6", `{"fn": "explode", "column": "t"}`, "UNDECLARED_FEATURE"},
		{"an unknown function", "1.7", `{"fn": "explode_all", "column": "t"}`, "UNKNOWN_GENERATOR"},
		{"no column", "1.7", `{"fn": "explode"}`, "MISSING_COLUMN"},
		{"a column the block does not project", "1.7", `{"fn": "explode", "column": "nope"}`, "COLUMN_NOT_FOUND"},
		{"the source name of an aliased column", "1.7", `{"fn": "explode", "column": "tags"}`, "COLUMN_NOT_FOUND"},
		{"several generators", "1.7", `[{"fn": "explode", "column": "t"}, {"fn": "explode", "column": "t"}]`, "MULTIPLE_GENERATORS"},
		{"an unknown field", "1.7", `{"fn": "explode", "column": "t", "outer": true}`, "MALFORMED_DOCUMENT"},
		{"a blank alias", "1.7", `{"fn": "explode", "column": "t", "as": [" "]}`, "MISSING_NAME"},
		{"a repeated alias", "1.7", `{"fn": "posexplode", "column": "t", "as": ["x", "x"]}`, "DUPLICATE_COLUMN"},
	}
	for _, c := range cases {
		err := parse(t, generatorDoc(c.version, c.generator))
		var typed *Error
		if !errors.As(err, &typed) || typed.Code != c.want {
			t.Errorf("%s: got %v, want %s", c.name, err, c.want)
		}
	}
}

// Spark computes a window in the same SELECT over the expanded rows. This
// engine computes it before, so the pair is refused rather than answered
// differently.
func TestAGeneratorAndAWindowInOneBlockAreRefused(t *testing.T) {
	raw := strings.Replace(generatorDoc("1.7", `{"fn": "explode", "column": "t"}`),
		`{"name": "id", "type": "bigint", "keep": true},`,
		`{"name": "id", "type": "bigint", "keep": true},
		 {"name": "id", "type": "bigint", "keep": true, "alias": "rn",
		  "transform": {"fn": "row_number", "window": {"orderBy": [{"column": "id"}]}}},`, 1)
	err := parse(t, raw)
	var typed *Error
	if !errors.As(err, &typed) || typed.Code != "GENERATOR_WITH_WINDOW" {
		t.Fatalf("got %v", err)
	}
}
