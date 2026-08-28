# 0001 — Discriminated unions in the pipeline schema use `if`/`then`, not `oneOf`

- **Status**: Accepted
- **Date**: 2026-07-30
- **Affects**: `docs/IMPLEMENTATION_BLUEPRINT.md` §3.2 (source discriminators),
  §3.5 (target load variants), `schemas/pipeline.schema.json`

## Context

The blueprint calls for the database/file source and the four target load modes
to be represented as discriminated unions. The obvious JSON Schema encoding is
`oneOf` over the variants.

Validating the first negative fixtures showed why that encoding is wrong for
this contract. A file source whose EBCDIC copybook reference was missing was
reported as:

```
/pipeline/blocks/1/source/kind: 'file' is not one of ['jdbc', 'odbc']
```

`oneOf` evaluates every branch and, when all fail, reports whichever error a
validator's heuristic ranks best. That is frequently the branch the author never
selected. The author sees a complaint about `kind` — which is correct — while
the real defect, the missing `layout.ref`, is not mentioned.

This is not only a test-ergonomics problem. The same errors are surfaced to
pipeline designers in the UI and to operators in engine logs, and both
validators (Ajv in the UI, `jsonschema` in the engine) behave this way.

## Decision

Encode every discriminated union in `pipeline.schema.json` as an object that
constrains the discriminator, plus an `allOf` of `if`/`then` pairs keyed on that
discriminator:

```json
{
  "type": "object",
  "required": ["kind"],
  "properties": { "kind": { "enum": ["jdbc", "odbc", "file", "iceberg", "delta"] } },
  "allOf": [
    { "if": { "properties": { "kind": { "enum": ["jdbc", "odbc"] } }, "required": ["kind"] },
      "then": { "$ref": "#/$defs/databaseSource" } },
    { "if": { "properties": { "kind": { "const": "file" } }, "required": ["kind"] },
      "then": { "$ref": "#/$defs/fileSource" } },
    { "if": { "properties": { "kind": { "enum": ["iceberg", "delta"] } }, "required": ["kind"] },
      "then": { "$ref": "#/$defs/tableSource" } }
  ]
}
```

Only the branch the author selected is applied, so an error is reported against
the field that is actually wrong. The same shape is used for `source` (on
`kind`), `load` (on `mode`), and the database `mode` table/sql rules.

`transformArg` keeps `oneOf`: both of its variants are shallow and the reported
path already points at the offending argument.

The negative fixtures pin the JSON Pointer **and** the keyword of the expected
error, so a future edit that reintroduces misleading diagnostics fails the
build rather than passing quietly.

## Alternatives considered

- **Keep `oneOf`.** Simplest, and rejected: it produces misleading errors for
  every union in the contract, in both validators.
- **`oneOf` plus OpenAPI-style `discriminator`.** Not part of JSON Schema
  2020-12; Ajv supports it only with a non-standard keyword and the Python
  validator does not support it at all. The contract must validate identically
  on both sides.
- **Keep `oneOf` and post-process errors in each consumer.** Pushes the same
  logic into the UI and the engine independently, and the blueprint explicitly
  forbids hiding policy inside adapters or UI components.

## Consequences

- Diagnostics name the field the author got wrong.
- Each variant must still declare `additionalProperties: false`; the outer
  discriminator object does not restrict properties on its own.
- An unknown discriminator value is caught once, by the `enum` on the
  discriminator, instead of producing one failure per branch.
- Variants are named `$defs` (`loadAppend`, `loadOverwrite`, `loadScd2`,
  `loadCdc`), which the engine's domain model in row 7 can mirror directly.
