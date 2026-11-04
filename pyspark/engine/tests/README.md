# engine/tests/

Engine test suite. The core pattern is **golden-file testing**: feed a pipeline JSON from `examples/` (or a test fixture) to the interpreter and assert on the produced plan and, with local Spark, the resulting dataframes.

Planned layers: schema-validation tests (bad JSONs must fail loudly), plan tests (DAG shape, topo order, auto-cache detection), execution tests against local Spark with tiny fixture data (joins, transforms, SCD2 merge behavior — new version rows, close-outs, unchanged rows untouched), round-trip tests shared with the UI (JSON → plan → JSON stability), and dry-run tests (full lifecycle on a local driver with simulated locations/events and empty schema-correct dataframes).
