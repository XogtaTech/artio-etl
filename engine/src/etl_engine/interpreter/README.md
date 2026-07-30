# engine · interpreter/

Turns a validated pipeline JSON into an **execution plan**:

- Builds the dataframe DAG from `blocks` and `joins`; resolves name references; topologically orders execution.
- **Auto-cache detection**: any dataframe referenced more than once is marked for `.cache()` (per the design decision — users don't declare caching; an optional per-block override exists in the schema).
- Produces a plan object the executor walks; the plan can also be pretty-printed without execution (milestone M1 deliverable, and useful for CI checks on pipeline PRs).

This is deliberately separate from execution so plans are testable without a Spark session.
