"""Where the shared contract lives.

This engine is one of two that run the same pipeline document, and both read
the one schema in `<repository>/schemas/`. There is no copy of it under
`pyspark/`: a second copy is how this engine came to stop at schema 1.5 while
the document format moved to 1.11.

The two registries in that directory are not interchangeable:

* `transform-registry.json` is generated from the Go engine's own function
  table (scripts/gen_ui_registry.py). It lists what artio-etl executes, which
  is what the editor offers, so a document that passes it runs on both engines.
* `transform-registry.spark.json` is harvested from Spark's own catalog. It is
  the right vocabulary for *this* engine, which hands any registered name to
  Spark. Its `aggregates` list is the short curated one, so
  `load_default_registry` adds the contract's aggregates (listagg, max_by,
  count_if, corr ...), every one of which is a Spark built-in.

`ETL_ENGINE_SCHEMAS` points both at another directory (the container image
mounts one); otherwise the repository this source tree sits in is used.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Mapping

_HERE = Path(__file__).resolve()
# engine/src/etl_engine/repository.py -> <repository>/pyspark/engine/src/etl_engine
REPOSITORY_ROOT = _HERE.parents[4]


def schemas_dir() -> Path:
    override = os.environ.get("ETL_ENGINE_SCHEMAS")
    return Path(override) if override else REPOSITORY_ROOT / "schemas"


def pipeline_schema_path() -> Path:
    return schemas_dir() / "pipeline.schema.json"


def spark_registry_path() -> Path:
    return schemas_dir() / "transform-registry.spark.json"


def contract_registry_path() -> Path:
    return schemas_dir() / "transform-registry.json"


#: Functions the contract registry lists and the Spark catalog harvest omits,
#: which this engine does run: some are SQL syntax rather than catalog functions
#: (`try_cast`, `timestampadd`, `timestampdiff`, `sha256`; implemented as forms in
#: transforms/apply.py), the rest are catalog functions the harvest dropped with
#: its higher-order class (`array_sort` without a comparator) or as operators
#: (`div`, `mod`, `like`, `ilike`, the shifts). What stays out on purpose, as in
#: ADR 0002: anything nondeterministic or session-dependent (`rand`, `uuid`,
#: `now`) and anything that takes a lambda.
CONTRACT_FUNCTIONS_SPARK_RUNS = (
    "array_sort", "div", "ilike", "like", "mod", "shiftleft", "shiftright",
    "shiftrightunsigned", "sha256", "timestampadd", "timestampdiff", "try_cast",
)


def load_default_registry() -> Mapping[str, Any]:
    """Spark's function catalog plus what the contract adds to it.

    * `functions`: the harvest of Spark's own catalog, plus the entries of
      `CONTRACT_FUNCTIONS_SPARK_RUNS` taken from the contract registry.
    * `aggregates`: the contract registry's aggregate vocabulary (the Spark
      harvest lists seven; the contract lists forty-one, every one a Spark
      built-in). The harvest's own entry wins where both name one.
    """
    registry = json.loads(spark_registry_path().read_text(encoding="utf-8"))
    contract = json.loads(contract_registry_path().read_text(encoding="utf-8"))
    aggregates = {entry["name"]: entry for entry in contract.get("aggregates", ())}
    aggregates.update({entry["name"]: entry for entry in registry.get("aggregates", ())})
    functions = {entry["name"]: entry for entry in registry.get("functions", ())}
    for entry in contract.get("functions", ()):
        if entry["name"] in CONTRACT_FUNCTIONS_SPARK_RUNS and entry["name"] not in functions:
            functions[entry["name"]] = entry
    merged = dict(registry)
    merged["functions"] = [functions[name] for name in sorted(functions)]
    merged["aggregates"] = [aggregates[name] for name in sorted(aggregates)]
    return merged
