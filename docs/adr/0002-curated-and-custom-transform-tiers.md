# 0002 — Transforms are exposed in two tiers: curated and custom

- **Status**: Accepted
- **Date**: 2026-07-30
- **Affects**: `docs/IMPLEMENTATION_BLUEPRINT.md` §4,
  `schemas/transform-registry.schema.json`, `schemas/transform-registry.json`,
  the block editor's transform picker

## Context

The blueprint says the overlay is the allowlist and the catalog must not be
exposed automatically. Curating the first 35 signatures showed the cost of that
rule taken literally: Spark 4.2 ships 574 functions, and an author who needs the
536th waits for a curation round trip. The obvious alternative — expose
everything — is worse, for reasons that are not a matter of taste:

- Aggregates, generators and window functions do not fit the block model. A
  generator changes row cardinality mid-projection; an aggregate needs grouping
  the model has no concept of.
- Nondeterministic and session-dependent functions break the guarantees the
  target modes rest on. A rerun that produces different values makes SCD2
  close-out and idempotent CDC replay wrong rather than merely surprising.
- `reflect` and `java_method` execute arbitrary code, and pipeline JSON is
  authored in a browser by users.
- Higher-order functions take lambda expressions, which the tagged
  literal/column argument model cannot express. Accepting raw expression text
  would reintroduce the injection surface the contract removes.
- `aes_encrypt`/`aes_decrypt` take key material as an argument, which would put a
  secret in the pipeline JSON that the schema forbids.
- The catalog carries no typed argument metadata, so auto-generated entries give
  the editor nothing to render and the semantic validator nothing to check.

## Decision

The registry carries two tiers, distinguished by a `curated` flag.

**Curated** (`curated` absent or true) — a reviewed signature from the overlay
with typed `arguments`. The editor renders a form: named fields, types, enums,
defaults. The semantic validator checks argument count, kind and type.

**Custom** (`curated: false`) — a catalog function that is safe but has no
reviewed signature. It carries `signature` (Spark's own usage string) and
`description` and deliberately carries **no `arguments`**, because nothing has
verified their shape. The editor exposes these through a custom option with
autocomplete over names and Spark's signature and prose on hover. Arguments are
still entered as tagged literal/column values, so the injection ban holds; only
per-argument type checking is unavailable.

Neither tier includes a function that is aggregate, generator, window,
nondeterministic, session-dependent, file, network, internal, higher-order or
credential-bearing. Those are excluded from the registry entirely rather than
listed as disabled, so they cannot be reached by either path.

Catalog entries that are not callable through the `fn` field are also excluded:
operators (`%`, `!`), and entries Spark documents only in operator form
(`expr1 in(...)`, `expr1 % expr2, or mod(...)`) — showing that text on hover
would teach syntax the contract does not accept.

Against the Spark 4.2 catalog this yields 410 exposed functions: 35 curated and
375 custom, out of 574 discovered.

## Alternatives considered

- **Curated only.** Safe and unusable at the tail; every new function is a
  release.
- **Expose all 574.** Rejected for the reasons above; the ones that matter are
  correctness and remote code execution, not taste.
- **Custom option over the raw catalog, filtered in the UI.** Puts the safety
  policy in a UI component, which the blueprint's definition of done forbids.

## Consequences

- Authors reach the long tail without waiting for curation.
- A custom-tier transform gets weaker validation: the engine confirms the name is
  registered and the arguments are tagged, but cannot check arity or types until
  the function is promoted into the overlay.
- Promotion is a pure overlay edit — add the signature and the entry moves tiers
  with no schema change.
- `mod` is currently excluded by the operator-form rule despite being safe and
  useful. It should be curated explicitly in the overlay rather than
  special-cased in the generator.
- The registry grows from 35 to 410 entries. It is generated and diffed by the
  golden test, so size is a review concern only when the Spark version changes.
