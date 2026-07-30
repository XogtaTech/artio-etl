# engine · transforms/

Applies column-level projection and transformation per the block's `columns` spec:

- **keep/drop** — projection first; dropped columns never flow downstream.
- **transform** — each kept column may carry one registered transform: a Spark SQL function name + args, applied via `F.expr` over the whitelisted vocabulary in `schemas/transform-registry.json`. The engine never evals arbitrary code — an unregistered function name is a validation error, and **argument constraints from the registry (type, allowed values, ranges, optionality) are revalidated here** — hand-edited JSONs can bypass the UI, so the engine trusts only the registry.

The registry is a thin wrapper over Spark's built-in function catalog — no custom function implementations live here. It's shared with the UI's transform picker, so what users can select is exactly what the engine can execute.
