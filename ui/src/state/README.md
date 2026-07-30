# ui · state/

Pipeline/canvas state management and (de)serialization:

- In-memory model mirrors the JSON schema's shape (blocks, joins, target) plus canvas-only presentation data (positions) kept in a separate namespace so the semantic JSON stays clean.
- **Serialization**: canvas state → pipeline JSON, validated against `schemas/pipeline.schema.json` before save.
- **Deserialization**: any valid pipeline JSON → canvas state — including hand-edited JSONs committed straight to Bitbucket. Round-trip fidelity (load → save produces an equivalent JSON) is a tested invariant.
- Enforces UI-side semantic rules that JSON Schema alone cannot check: unique dataframe names and valid join/target references. Multiple targets are supported, and any named dataframe may be targeted.
- Persists canvas positions in the optional `pipeline.design` namespace defined by the implementation blueprint; selection and open-panel state remain ephemeral.
