# engine · transforms/

Applies column-level projection and transformation per the block's `columns` spec:

- **keep/drop** — projection first; dropped columns never flow downstream.
- **transform** — each kept column may carry one registered transform: a Spark SQL function name + args from the allowlisted vocabulary in `schemas/transform-registry.json`. The engine never evals arbitrary code — an unregistered function name is a validation error, and **argument constraints from the registry (type, allowed values, ranges, optionality) are revalidated here** — hand-edited JSONs can bypass the UI, so the engine trusts only the registry.

The registry is a thin wrapper over Spark's built-in function catalog — no custom function implementations live here. It's shared with the UI's transform picker, so what users can select is exactly what the engine can execute.

## Dispatch (`apply.py`)

Expressions are built with the `Column` API and dispatched through
`F.call_function(name, owning_column, *args)`: the name comes from the registry
allowlist and every argument is a `Column` — `F.lit` for a literal, `F.col` for
a column reference. No executable expression string is assembled from pipeline
values, so a quote inside a literal is data rather than SQL. That is why `F.expr`
does not appear here, despite the blueprint allowing it behind an escaping
renderer: there is nothing left for it to do.

The owning column is the implicit first argument (blueprint §3.3); declared
`args` follow it. Output names are `alias ?? name`, and a block that would
produce one name twice fails before the select rather than leaving Spark with
two identically named columns.

