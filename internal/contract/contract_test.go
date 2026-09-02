package contract

import (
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

// The ladder is read in full. Iceberg sources need 1.5, and refusing that
// version made every Iceberg pipeline unrunnable here even though the engine
// reads them; what it cannot honour is refused by name instead.
func TestEveryDeclaredContractVersionIsRead(t *testing.T) {
	for _, v := range []string{"1.0", "1.1", "1.2", "1.3", "1.4", "1.5", "1.6", "1.7"} {
		raw := strings.Replace(validDoc, `"version": "1.0"`, `"version": "`+v+`"`, 1)
		if _, err := Parse([]byte(raw)); err != nil {
			t.Errorf("version %s was refused: %v", v, err)
		}
	}
	raw := strings.Replace(validDoc, `"version": "1.0"`, `"version": "1.9"`, 1)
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
