# ui · canvas/

The core editor: a canvas of **blocks**, each a named dataframe.

- Source blocks show connection + table/SQL (or file + layout) summary; unique names enforced at creation.
- Join nodes connect two upstream blocks and produce a new named block — chains compose (df1+df2→df3, df3+df4→df6).
- Edges render the dataflow; the canvas is the visual form of the JSON's `blocks` + `joins` + `targets` arrays, nothing more.
- Any block can be marked as a **target load** (visual badge on the block); marking opens the target panel. Multiple targets per pipeline are fine.
- Empty canvas uses the standard diamond empty state.

Interaction principle: everything placed on the canvas must be expressible in the pipeline JSON schema — the canvas cannot represent a state the JSON can't capture.
