"""Deterministic transform-registry generation.

Reads the Spark function catalog, keeps only what the overlay allowlists, and
emits the curated-tier registry (`pyspark/engine/tests/golden/curated-registry.json` by
default; the shipped registries in `schemas/` are generated elsewhere). Re-running against the same catalog and
overlay must produce a byte-identical file, so every ordering and every string is
normalised here rather than left to dictionary or catalog order.

Spark is only touched by `read_spark_catalog`; everything else operates on plain
data so the generator is testable without a session.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

WHITESPACE = re.compile(r"\s+")
FUNCTION_NAME = re.compile(r"^[a-z_][a-z0-9_]*$")

# Classes whose results depend on the row, the session, or the environment
# rather than the input column alone. Curated or not, these are never enabled.
UNSAFE_CLASS_MARKERS: Sequence[tuple] = (
    (".expressions.aggregate.", "aggregate"),
    (".catalyst.expressions.windowExpressions", "window"),
    (".expressions.Generator", "generator"),
)

UNSAFE_NAMES: Mapping[str, str] = {
    "rand": "nondeterministic",
    "randn": "nondeterministic",
    "random": "nondeterministic",
    "uuid": "nondeterministic",
    "shuffle": "nondeterministic",
    "spark_partition_id": "nondeterministic",
    "monotonically_increasing_id": "nondeterministic",
    "input_file_name": "file",
    "input_file_block_start": "file",
    "input_file_block_length": "file",
    "current_timestamp": "session-dependent",
    "current_date": "session-dependent",
    "now": "session-dependent",
    "localtimestamp": "session-dependent",
    "current_user": "session-dependent",
    "user": "session-dependent",
    "session_user": "session-dependent",
    "current_catalog": "session-dependent",
    "current_database": "session-dependent",
    "current_schema": "session-dependent",
    "java_method": "internal",
    "reflect": "internal",
    "version": "internal",
}

AGGREGATE_NAMES = frozenset({
    "count", "sum", "avg", "mean", "min", "max", "first", "last", "collect_list",
    "collect_set", "stddev", "variance", "corr", "covar_pop", "covar_samp",
    "approx_count_distinct", "percentile", "percentile_approx", "any_value",
})

GENERATOR_NAMES = frozenset({"explode", "explode_outer", "posexplode", "posexplode_outer", "inline", "inline_outer", "stack"})

# Higher-order functions take lambda expressions. The tagged literal/column
# argument model cannot express a lambda, and accepting raw expression text
# would reintroduce the SQL injection surface the contract removes.
HIGHER_ORDER_NAMES = frozenset({
    "aggregate", "reduce", "transform", "transform_keys", "transform_values",
    "filter", "exists", "forall", "zip_with", "map_filter", "map_zip_with",
    "array_sort", "sort_array",
})

# Functions that take key material as an argument would place a secret in the
# pipeline JSON, which the pipeline contract forbids outright.
CREDENTIAL_BEARING_NAMES = frozenset({"aes_encrypt", "aes_decrypt", "try_aes_decrypt", "try_aes_encrypt"})

# Artio's own session functions (artio_detokenize, artio_decrypt, from the Artio
# reveal jar's extension or etl_engine.reveal.spark.register) call a vault over the network under the
# session's workload identity. A pipeline reveals through a column's `reveal`
# property, which the vault grants per purpose; the registry never offers a
# function that reaches a vault, whatever session it was generated in.
ARTIO_SESSION_PREFIX = "artio_"


class RegistryGenerationError(RuntimeError):
    """Raised when the catalog and the overlay disagree."""


@dataclass(frozen=True)
class CatalogFunction:
    """One entry discovered in the Spark function catalog."""

    name: str
    class_name: str = ""
    description: str = ""


def normalise(text: str) -> str:
    """Collapse whitespace so catalog formatting cannot churn the output."""
    return WHITESPACE.sub(" ", text or "").strip()


def disabled_reason(function: CatalogFunction) -> Optional[str]:
    """Return why a function must not be exposed, or None when it is safe.

    Classification is by name first because Spark's class names are not a
    reliable discriminator for every builtin.
    """
    if function.name in UNSAFE_NAMES:
        return UNSAFE_NAMES[function.name]
    if function.name in AGGREGATE_NAMES:
        return "aggregate"
    if function.name in GENERATOR_NAMES:
        return "generator"
    if function.name in HIGHER_ORDER_NAMES:
        return "higher-order"
    if function.name in CREDENTIAL_BEARING_NAMES:
        return "credential-bearing"
    if function.name.startswith(ARTIO_SESSION_PREFIX):
        return "network/credential-bearing"
    for marker, reason in UNSAFE_CLASS_MARKERS:
        if marker in function.class_name:
            return reason
    return None


def build_registry(
    catalog: Iterable[CatalogFunction],
    overlay: Mapping[str, Any],
    spark_version: str,
) -> Dict[str, Any]:
    """Merge the discovered catalog with the curated overlay.

    Every overlay entry must exist in the catalog: a name that Spark does not
    provide would otherwise be silently absent from the registry and fail only
    when an author tried to use it.
    """
    discovered = {function.name: function for function in catalog}
    curated = overlay["functions"]

    missing = sorted(set(curated) - set(discovered))
    if missing:
        raise RegistryGenerationError(
            "overlay names {} function(s) absent from the Spark catalog: {}".format(
                len(missing), ", ".join(missing)
            )
        )

    functions: List[Dict[str, Any]] = []
    for name in sorted(curated):
        signature = curated[name]
        entry: Dict[str, Any] = {
            "name": name,
            "group": signature["group"],
            "description": normalise(signature["description"]),
            "returnType": signature["returnType"],
            "arguments": [dict(argument) for argument in signature["arguments"]],
            "inputTypes": list(signature["inputTypes"]),
            "enabled": True,
        }
        reason = disabled_reason(discovered[name])
        if reason is not None:
            entry["enabled"] = False
            entry["disabledReason"] = reason
        functions.append(entry)

    # Second tier: catalog functions that are safe but have no reviewed
    # signature. The editor offers these through its custom option, where the
    # signature and description drive autocomplete and hover. They carry no
    # `arguments`, so nothing pretends to know their shape.
    for name in sorted(set(discovered) - set(curated)):
        function = discovered[name]
        # Operators such as `%` and `!` appear in the catalog but are not
        # callable through the `fn` field, which takes a function name.
        if not FUNCTION_NAME.match(name):
            continue
        if disabled_reason(function) is not None:
            continue
        parsed = split_usage(function.description)
        if parsed is None:
            continue
        signature, prose = parsed
        # Spark documents some entries by their operator form (`expr1 in(...)`,
        # `expr1 % expr2, or mod(...)`). Those are not callable through `fn`, and
        # showing that text on hover would teach the wrong syntax.
        if not signature.startswith(name + "("):
            continue
        functions.append({
            "name": name,
            "group": "custom",
            "description": prose,
            "returnType": "any",
            "inputTypes": ["any"],
            "enabled": True,
            "curated": False,
            "signature": signature,
        })

    # Sorting by group then name keeps related transforms together in the UI
    # and makes the generated file stable across catalog orderings.
    functions.sort(key=lambda item: (item["group"], item["name"]))

    return {
        "version": "1.0",
        "sparkVersion": short_version(spark_version),
        "functions": functions,
        "aggregates": build_aggregates(discovered, overlay),
    }


def build_aggregates(
    discovered: Mapping[str, CatalogFunction],
    overlay: Mapping[str, Any],
) -> List[Dict[str, Any]]:
    """The aggregate tier, from the overlay's `aggregates` allowlist.

    Two checks that the function tier does not need. A name must exist in the
    catalog, as for functions — but it must *also* be one Spark classifies as an
    aggregate, because a transform smuggled in here would be dispatched over a
    grouped frame where it has no reduction to perform, and Spark's error for
    that names the column rather than the mistake.
    """
    curated: Mapping[str, Any] = overlay.get("aggregates") or {}

    missing = sorted(set(curated) - set(discovered))
    if missing:
        raise RegistryGenerationError(
            "overlay names {} aggregate(s) absent from the Spark catalog: {}".format(
                len(missing), ", ".join(missing)
            )
        )

    not_aggregates = sorted(name for name in curated if name not in AGGREGATE_NAMES)
    if not_aggregates:
        raise RegistryGenerationError(
            "overlay lists {} name(s) under `aggregates` that Spark does not "
            "aggregate: {}".format(len(not_aggregates), ", ".join(not_aggregates))
        )

    aggregates: List[Dict[str, Any]] = []
    for name in sorted(curated):
        signature = curated[name]
        entry: Dict[str, Any] = {
            "name": name,
            "description": normalise(signature["description"]),
            "returnType": signature["returnType"],
            "inputTypes": list(signature["inputTypes"]),
            "enabled": True,
        }
        # `disabled_reason` reports "aggregate" for every name here, which is the
        # point of this tier rather than a defect. Only the other classes — unsafe,
        # credential-bearing, generator — can disable an entry.
        reason = disabled_reason(discovered[name])
        if reason is not None and reason != "aggregate":
            entry["enabled"] = False
            entry["disabledReason"] = reason
        aggregates.append(entry)
    return aggregates


def split_usage(description: str) -> Optional[tuple]:
    """Split Spark's `name(args) - prose` usage string.

    Returns None when the catalog gives no usable signature, which is how
    operators and undocumented builtins are kept out of autocomplete.
    """
    text = normalise(description)
    if " - " not in text:
        return None
    signature, _, prose = text.partition(" - ")
    signature = signature.strip()
    prose = prose.strip()
    if not signature or "(" not in signature or not prose:
        return None
    if not prose.endswith("."):
        prose += "."
    return signature, prose


def short_version(spark_version: str) -> str:
    """Reduce a full Spark version to the major.minor the registry records."""
    parts = spark_version.split(".")
    if len(parts) < 2 or not parts[0].isdigit() or not parts[1].isdigit():
        raise RegistryGenerationError("unrecognised Spark version: {!r}".format(spark_version))
    return "{}.{}".format(parts[0], parts[1])


def render(registry: Mapping[str, Any]) -> str:
    """Serialise deterministically, with a trailing newline for clean diffs."""
    return json.dumps(registry, indent=2, ensure_ascii=False) + "\n"


def read_spark_catalog(spark: Any) -> List[CatalogFunction]:
    """Read the function catalog from a live Spark session."""
    return [
        CatalogFunction(
            name=function.name,
            class_name=getattr(function, "className", "") or "",
            description=normalise(getattr(function, "description", "") or ""),
        )
        for function in spark.catalog.listFunctions()
    ]


def generate(overlay_path: Path, catalog: Iterable[CatalogFunction], spark_version: str) -> str:
    overlay = json.loads(overlay_path.read_text(encoding="utf-8"))
    return render(build_registry(catalog, overlay, spark_version))


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Regenerate the registry from a live Spark session."""
    import argparse

    from pyspark.sql import SparkSession

    repository_root = Path(__file__).resolve().parents[4]
    parser = argparse.ArgumentParser(description="Regenerate the transform registry from Spark")
    parser.add_argument("--overlay", type=Path, default=repository_root / "schemas/transform-registry.overlay.json")
    # Never schemas/transform-registry.json: that file is generated from the Go
    # engine's function table (scripts/gen_ui_registry.py) and this generator's
    # curated tier is a different registry. See etl_engine/repository.py.
    parser.add_argument(
        "--output",
        type=Path,
        default=repository_root / "pyspark/engine/tests/golden/curated-registry.json",
    )
    parser.add_argument(
        "--catalog-snapshot",
        type=Path,
        default=repository_root / "schemas/fixtures/registry/spark-catalog.json",
        help="Where to record the catalog the registry was generated from",
    )
    arguments = parser.parse_args(argv)

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("etl-engine-registry")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        catalog = read_spark_catalog(spark)
        version = spark.version
    finally:
        spark.stop()

    snapshot = {
        "sparkVersion": version,
        "functions": [
            {"name": item.name, "className": item.class_name, "description": item.description}
            for item in sorted(catalog, key=lambda item: item.name)
        ],
    }
    arguments.catalog_snapshot.write_text(
        json.dumps(snapshot, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    arguments.output.write_text(
        generate(arguments.overlay, catalog, version), encoding="utf-8"
    )
    print("wrote {} from {} catalog functions".format(arguments.output, len(catalog)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
