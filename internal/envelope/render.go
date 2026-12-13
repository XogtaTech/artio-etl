package envelope

import (
	"fmt"
	"strings"
)

// Document renders the envelope as docs/SUPPORTED.md.
//
// The document is generated rather than written so that it cannot fall behind
// the code: a function added to the registry changes the count here, a
// provider whose capability entry changes changes the row here, and the gate
// fails if the file in the tree is not what this produces. A support statement
// nobody can quietly contradict is worth more than a longer one that anybody
// can.
func Document() string {
	var b strings.Builder
	b.WriteString(`# The supported execution contract

What this engine supports, and what happens outside it.

This file is generated from internal/envelope. Do not edit it by hand — edit
the package and run ` + "`go run ./cmd/supported`" + `. The release gate fails if
the two disagree, which is the point: the statement and the behaviour are the
same object.

## How to read the "held by" column

- **refused** — a pipeline outside this boundary is rejected before any data is
  read. The boundary is a bound.
- **detected** — a pipeline outside this boundary runs, and the run reports
  afterwards that it was outside. This is a measurement, not a bound. Every
  such row names what is missing to make it one.

The distinction is deliberate and is not a formality. An engine that reports
excessive memory after the fact has told you something true about a run that
already happened; it has not kept a promise about the next one.

`)
	for _, dim := range []string{DimOperations, DimNumbers, DimProviders, DimWorkload} {
		fmt.Fprintf(&b, "## %s\n\n", strings.ToUpper(dim[:1])+dim[1:])
		for _, bound := range Boundaries() {
			if bound.Dimension != dim {
				continue
			}
			fmt.Fprintf(&b, "### %s\n\n", bound.Name)
			fmt.Fprintf(&b, "- **Supported:** %s\n", bound.Inside)
			fmt.Fprintf(&b, "- **Outside:** %s\n", bound.Outside)
			fmt.Fprintf(&b, "- **Held by:** %s\n", bound.How)
			if bound.Missing != "" {
				fmt.Fprintf(&b, "- **To make it a bound:** %s\n", bound.Missing)
			}
			b.WriteString("\n")
		}
	}

	unbounded := Unbounded()
	fmt.Fprintf(&b, "## What is not yet bounded\n\n")
	if len(unbounded) == 0 {
		b.WriteString("Nothing: every boundary above is refused rather than measured.\n")

		return b.String()
	}
	fmt.Fprintf(&b, "%d of %d boundaries are measured rather than enforced. They are listed here "+
		"together so the shortfall is one paragraph rather than something a reader has to "+
		"assemble from the tables above.\n\n", len(unbounded), len(Boundaries()))
	for _, bound := range unbounded {
		fmt.Fprintf(&b, "- **%s** (%s) — %s\n", bound.Name, bound.Dimension, bound.Missing)
	}

	return b.String()
}
