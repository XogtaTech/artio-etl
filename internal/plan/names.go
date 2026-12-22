package plan

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/execute"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
	"github.com/xogtatech/artio-etl/internal/quality"
)

// Names a node uses downstream of a block are checked here, against the
// schema the run will give it, so a name the run would not find is a refusal
// before anything opens rather than a COLUMN_NOT_FOUND part-way through a run.
//
// The case that matters most is a column a block reads but does not keep
// (keep is false while another column is kept): it never leaves the block,
// and a revealed one has by then been asked of its vault. Egress follows what
// the block keeps, so a join filter naming such a column is not a revealed
// use; the run could not evaluate it either, and now neither validate nor run
// gets that far. The check is the run's own (FilterFunc, quality.Evaluate):
// a name is found when the node's schema has it, here compared without case,
// so nothing the run accepts is refused.

// paramPlaceholder is a run parameter's ${name}. A run substitutes it before
// the plan is made; validate has no values, and a placeholder never names a
// column, so it is read as NULL.
var paramPlaceholder = regexp.MustCompile(`\$\{[A-Za-z_][A-Za-z0-9_]*\}`)

// droppedColumns maps each column a block reads but does not keep, by its
// lower-cased name, to the block.
func droppedColumns(doc *contract.Document) map[string]string {
	out := map[string]string{}
	for _, b := range doc.Pipeline.Blocks {
		kept := execute.KeptColumns(b.Columns)
		if len(kept) == len(b.Columns) {
			continue
		}
		for _, c := range b.Columns {
			if !c.Keep {
				out[strings.ToLower(c.Name)] = b.Name
			}
		}
	}
	return out
}

type nameCheck struct {
	dropped map[string]string
}

// column refuses name unless fields has it.
func (n nameCheck) column(node, ptr, name string, fields []frame.Field) error {
	for _, f := range fields {
		if strings.EqualFold(f.Name, name) {
			return nil
		}
	}
	if b, ok := n.dropped[strings.ToLower(name)]; ok && b != node {
		return fmt.Errorf("COLUMN_NOT_FOUND: %s: %s names %q, which block %q reads but does not keep "+
			"(other columns of it are marked keep, and only those leave it); mark it keep, or name a column %s receives",
			ptr, node, name, b, node)
	}
	return fmt.Errorf("COLUMN_NOT_FOUND: %s: %s names %q, which is not a column it receives", ptr, node, name)
}

// predicate refuses a predicate naming a column fields does not have. One
// that does not compile is left to the compile that runs it, which reports
// it.
func (n nameCheck) predicate(node, ptr, text string, fields []frame.Field) error {
	e, err := compileText(paramPlaceholder.ReplaceAllString(text, "NULL"))
	if err != nil {
		return nil
	}
	for _, c := range e {
		if err := n.column(node, ptr, c, fields); err != nil {
			return err
		}
	}
	return nil
}

// quality refuses a target's quality rule naming a column fields does not
// have.
func (n nameCheck) quality(node, ptr string, q *quality.Spec, fields []frame.Field) error {
	if q == nil {
		return nil
	}
	for i, r := range q.Columns {
		if err := n.column(node, fmt.Sprintf("%s/quality/columns/%d/column", ptr, i), r.Column, fields); err != nil {
			return err
		}
	}
	for i, r := range q.Rows {
		if err := n.predicate(node, fmt.Sprintf("%s/quality/rows/%d/expression", ptr, i), r.Expression, fields); err != nil {
			return err
		}
	}
	return nil
}

func compileText(text string) ([]string, error) {
	e, err := predicate.Compile(text)
	if err != nil {
		return nil, err
	}
	return e.Columns(), nil
}
