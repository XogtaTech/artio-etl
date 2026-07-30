# schemas/

**The shared contract between the UI and the engine.** This folder is why the project is a monorepo: both sides validate against the same files, so they can never drift apart silently.

- **pipeline.schema.json** — JSON Schema (draft 2020-12) for pipeline definitions. The UI validates on save; the engine validates on fetch. A pipeline JSON that fails validation is rejected on both sides — including hand-edited JSONs committed straight to Bitbucket.
- **transform-registry.json** (planned) — a **UI wrapper over Spark's built-in SQL functions** (nothing reinvented): per function, the metadata the picker needs — name, signature/arity, argument hints, grouping — plus **per-argument constraints** (type, optionality/defaults, allowed values, ranges), enforced by the UI at design time and revalidated by the engine before execution. Generated from Spark's own function catalog with a curated overlay; the engine executes by handing the call straight to Spark. Drives the UI's transform picker AND the engine's validation, so the picker and the runtime never disagree.

Structural rules enforced here include the mandatory `version` field, named connection references, transform argument shapes, and load-mode shapes. Cross-document and graph rules — unique dataframe names, resolved references, registry membership, cycle detection, and credential-pattern rejection — are enforced by the shared semantic validators described in `docs/IMPLEMENTATION_BLUEPRINT.md`.

Schema changes require a version bump and must keep the engine able to read older versions.
