# ui/

**React + Vite** web app — the design surface. Follows the xogtatech house design system used by Palate and Raaga (sidebar shell with active-pill nav, "BY XOGTATECH" brand block, eyebrow+title headers, small-caps labels, white rounded cards, blue primary buttons, dark-mode toggle).

The UI produces and consumes **pipeline JSON** exclusively — it never talks to Spark directly. Saving commits the JSON to Bitbucket via the API service; loading re-renders any valid JSON back onto the canvas (round-trip fidelity is a hard requirement).

Layout:

- `src/shell/` — app chrome: sidebar, header, theming
- `src/canvas/` — the block canvas: dataframe blocks, join nodes, edges
- `src/panels/` — block expansion panels: column grid (keep/drop/transform), source config, join config, target settings
- `src/api/` — client for the control-plane API (connections, discovery, pipelines, runs)
- `src/screens/LineageScreen.tsx` — the project-wide lineage graph: every
  pipeline and every dataset, with the edges between them. The canvas shows one
  document; this answers "who else reads this table", which no single document
  can. Built from the documents themselves, so a pipeline that has never run
  appears. Dataset names come from `src/state/lineage.ts`, which mirrors the
  engine's `internal/lineage` and is pinned to it by goldens emitted from
  `snook-etl lineage --dir` — if the two ever disagree the graph quietly splits
  into disconnected halves, so a test fails instead.
- `src/state/` — canvas/pipeline state and JSON (de)serialization against `schemas/pipeline.schema.json`
- `src/screens/` — one module per screen, assembled by the shell

Screens (v1): Overview, Pipelines (list + canvas editor), Connections, Runs, Settings.

## Running it

```sh
cd ui
npm install
npm run dev        # http://localhost:5173
npm run build      # typecheck, then production bundle
```

`/v1` is proxied to `http://127.0.0.1:8000` (the control-plane API), so the
browser stays same-origin and no CORS configuration is needed in development.
Start it alongside for live pipelines, connections, runs and **Save**:

```sh
PYTHONPATH=services/api/src:engine/src \
CONTROL_PLANE_ENGINE_TOKEN=dev-engine-token \
  .venv/bin/python -m control_plane.main --port 8000
```

When the API is not running the editor loads the two pipelines in `examples/`
and shows an explicit **offline** state — a missing backend must not look like a
working system with no data.

Saving sends the SHA the document was loaded at. If someone else committed
first the API answers `409` and the editor says so, naming the current SHA:
nothing is overwritten, and the edit is re-based by re-opening the pipeline.

**New** creates a draft that lives only in the browser. Saving it takes its path
from the pipeline's name (`<name>.pipeline.json`) and an empty base SHA, which
is how the API is told this is a create rather than an update; the draft then
becomes an ordinary pipeline and the list re-reads.

Save is not disabled when the API looked absent at page load — that reading is a
snapshot, and a button dead from a stale check gives an author nothing to act
on. Pressing it attempts the save and says what happened.

The control-plane API compiles the schema at startup, so restart it after a
contract change; otherwise it will refuse a document the editor considers
valid.

## How it hangs together

- **The document is the state.** The canvas, the inspector and the JSON tab are
  three renderings of one `PipelineDocument`. There is no second copy of a name,
  a column list or a join key to fall out of step, which is what makes
  round-trip fidelity structural rather than a test.
- **Contract files are imported, not copied.** Validation uses
  `schemas/pipeline.schema.json` (Ajv, draft 2020-12 — the same dialect the
  engine validates with) and the transform picker reads
  `schemas/transform-registry.json`. A copy could drift; an import cannot.
- **Semantic checks mirror the engine's** — unique dataframe names, resolved
  references, no cycles, cross joins without keys — so an author sees them while
  editing rather than in CI.
- **Canvas positions live in `pipeline.design`**, which the engine preserves and
  ignores. Nodes without a saved position are laid out by dependency depth, so a
  hand-edited JSON opens as a readable graph instead of a pile at the origin.
- **The function picker is a type-ahead, not a list.** 410 functions cannot be
  navigated in a grouped select — you would have to know the group and the name
  before you could look either up. Matches rank by exact name, then prefix, then
  substring, then description, with curated signatures ahead of custom-tier
  entries; ↑/↓/Enter work throughout.
- **Transform arguments are typed forms built from the registry.** An enum
  becomes a select, a numeric bound becomes min/max, a `literal-or-column`
  argument gets a kind toggle, and a variadic tail can be extended. The owning
  column is the implicit first argument and is shown in the call preview but
  never stored as one. Raw SQL is not accepted anywhere: a tagged
  literal/column pair is the only argument shape the contract has.
- **Quality rules are authored, not hand-edited.** Adding rules to a block or a
  target creates the dead-letter destination with them, because the contract
  requires one and a destination an author can skip is one they will
  (ADR 0005). Column rules pick from the columns the dataframe actually
  produces — including when it is a join — and the same checks the engine's
  semantic stage runs happen while you type: unknown column, duplicate rule,
  dead-letter table pointed at its own target.
- **The document claims the version it needs.** Quality arrived in schema 1.1,
  so adding a rule moves the document to 1.1 and removing the last one moves it
  back — a pipeline that declares no rules stays readable by a 1.0 engine.
- **A condition is authored, not written as an expression.** `when` holds one
  comparison (ADR 0006), so the editor can check it against the parameter's
  declared type while it is being typed — a guard comparing a `bigint` to
  `"yesterday"` does not fail at run time, it silently skips a branch and the
  pipeline "works" while writing nothing. The panel distinguishes the two kinds
  by what they cost an author: a run parameter is known before the run, so the
  engine's plan shows which branch executes; a row count is only known mid-run.
- **Routing is a passthrough, not a self-join.** `+ Add passthrough` derives a
  named dataframe from one input with `type: "passthrough"`; two of them over one
  source send rows to two targets. The panel switches a node *into* a valid shape
  when its type changes — picking `passthrough` drops the right side and the keys
  and seeds a predicate; picking a keyed type back restores a right side and
  chooses a key *against that new input* — so the editor never leaves behind a
  document its own validator rejects.
- **One resolver answers "what columns does this produce".** `producedColumns`
  walks the whole chain and every caller delegates to it. Two shallow copies of
  that logic previously stopped at the first derived input, which is how a
  passthrough over `source -> a -> b` got seeded with a predicate naming a
  column that does not exist — valid to the schema, and a Spark analysis error
  at run time. It is recursion-guarded, because a half-edited document can hold
  a cycle and rendering has to survive long enough to report it.
- **A conditional node is drawn as conditional.** Dashed border, dashed accent
  and a chip reading `runs only if …` or `writes only if …`, because a canvas
  that draws a branch that may not run identically to one that always does is
  telling the author something untrue.
- **Argument checks match the engine's**, from the same registry — arity, kind,
  JSON type, enum, minimum/maximum, pattern — with the same error codes and JSON
  Pointers, so a problem reads the same in the editor and in CI.
