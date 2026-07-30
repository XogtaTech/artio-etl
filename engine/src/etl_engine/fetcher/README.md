# engine · fetcher/

Gets the pipeline definition and guarantees it's trustworthy input:

- Fetches the pipeline JSON from **Bitbucket** at a given ref (branch/tag/commit) using the engine's read-only token.
- Records the resolved **commit SHA** for the run manifest (every run is traceable to an exact version).
- Validates the JSON against `schemas/pipeline.schema.json` — the engine-side half of the two-sided validation contract. Anything invalid is rejected before Spark is touched.
- Also fetches referenced layout artifacts (e.g. `layouts/*.cpy` copybooks) from the same repo/ref.
