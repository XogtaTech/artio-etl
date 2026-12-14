package execute

import (
	"github.com/xogtatech/artio-etl/internal/aggregate"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/transforms"
	"github.com/xogtatech/artio-etl/internal/window"
)

// windowOf converts the contract's declared OVER clause into the transform
// package's own shape — the two are kept separate so the filter evaluator can
// use window ordering without importing the document schema.
func windowOf(w *contract.Window) window.Spec {
	if w == nil {
		return window.Spec{}
	}
	out := window.Spec{PartitionBy: w.PartitionBy}
	for _, o := range w.OrderBy {
		out.OrderBy = append(out.OrderBy, window.Order{Column: o.Column, Desc: o.Desc})
	}
	return out
}

// AggregateSpec carries a declared aggregate across to the package that
// executes it, every field of it: a field dropped here would be a flag the
// document set and the engine never saw.
func AggregateSpec(a contract.Aggregate) aggregate.Spec {
	return aggregate.Spec{
		Column: a.Column, Fn: a.Fn, Alias: a.Alias, Args: aggregateArgs(a.Args),
		Distinct: a.Distinct, WithinGroup: a.WithinGroup,
	}
}

// aggregateArgs carries a declared aggregate argument through to the grouping,
// mirroring literalArgs below. The two packages keep their own argument types
// so neither depends on the document schema.
func aggregateArgs(args []contract.Arg) []aggregate.Arg {
	if len(args) == 0 {
		return nil
	}
	out := make([]aggregate.Arg, len(args))
	for i, a := range args {
		out[i] = aggregate.Arg{Kind: aggregate.ArgKind(a.Kind), Value: a.Value}
	}
	return out
}

// literalArgs converts declared transform arguments for the window path,
// which builds its Call once rather than per row.
func literalArgs(args []contract.Arg) []transforms.Arg {
	if len(args) == 0 {
		return nil
	}
	out := make([]transforms.Arg, len(args))
	for i, a := range args {
		out[i] = transforms.Arg{Kind: transforms.ArgKind(a.Kind), Value: a.Value}
	}
	return out
}
