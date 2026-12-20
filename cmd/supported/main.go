// Renders docs/SUPPORTED.md from internal/envelope.
//
// The document is generated so that it cannot drift from the engine it
// describes. ci/check.sh runs this and fails if the result differs from what
// is in the tree.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/xogtatech/artio-etl/internal/envelope"
)

func main() {
	out := flag.String("o", "docs/SUPPORTED.md", "where to write the document; - for stdout")
	flag.Parse()

	doc := envelope.Document()
	if *out == "-" {
		fmt.Print(doc)
		return
	}
	if err := os.WriteFile(*out, []byte(doc), 0o644); err != nil { // #nosec G306 -- the generated SUPPORTED document, public by intent; path from its -o flag
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
