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
	for _, lim := range []string{"0", "-1"} {
		raw := strings.Replace(validDoc,
			`"columns": [{"name": "id", "type": "int"}]`,
			`"columns": [{"name": "id", "type": "int"}], "limit": `+lim, 1)
		if _, err := Parse([]byte(raw)); err == nil {
			t.Errorf("limit %s was accepted", lim)
		} else if !strings.Contains(err.Error(), "INVALID_LIMIT") {
			t.Errorf("limit %s: %v, want INVALID_LIMIT", lim, err)
		}
	}
	raw := strings.Replace(validDoc,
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
