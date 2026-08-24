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
