# ui · state/

Pipeline/canvas state management and (de)serialization:

- In-memory model mirrors the JSON schema's shape (blocks, joins, target) plus canvas-only presentation data (positions) kept in a separate namespace so the semantic JSON stays clean.
- **Serialization**: canvas state → pipeline JSON, validated against `schemas/pipeline.schema.json` before save.
- **Deserialization**: any valid pipeline JSON → canvas state — including hand-edited JSONs committed straight to Bitbucket. Round-trip fidelity (load → save produces an equivalent JSON) is a tested invariant.
- Enforces UI-side rules the schema also checks: unique dataframe names, join references to existing blocks, single final target.
