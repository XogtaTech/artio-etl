"""What a target may ask of the pipeline that feeds it (contract 1.8).

A guarantee is a property the author needs the table to have; the engine answers
whether the pipeline as written delivers it and refuses if not. It never changes
a plan to make one true. The three are the Go engine's, with its definitions:

* `exact-numbers`: no approximate number reaches the table. Answered from the
  dataframe's schema, so it runs once the dataframes exist and before the first
  write (`check_exact_numbers`).
* `replayable`: running the target again leaves the same table. An overwrite
  replaces what it wrote and a keyed merge finds the rows it wrote; an append adds
  them again.
* `no-delete-files`: the table holds data files only. Merge-on-read writes delete
  files; this engine's loads are copy-on-write unless a strategy says otherwise.
"""

from __future__ import annotations

from typing import Any, List, Optional, Tuple

from etl_engine.errors import ErrorCode, ResolutionError, ValidationError, pointer

KNOWN_GUARANTEES = ("exact-numbers", "no-delete-files", "replayable")


def static_guarantee_failure(name: str, load: Any) -> Optional[str]:
    """Why the load alone cannot deliver `name`, or None. Needs no dataframe."""
    mode = str(load.mode)
    if name == "replayable":
        if mode in {"overwrite", "scd2", "upsert", "merge"}:
            return None
        if mode == "append":
            return (
                "an append adds its rows again on a second run; use overwrite (with an "
                "overwriteFilter to keep the other days) or a keyed merge"
            )
        return "load mode {!r} is not one this engine can call replayable".format(mode)
    if name == "no-delete-files":
        strategy = (load.strategy or "").strip().lower()
        if strategy == "merge-on-read":
            return (
                "the load asks for merge-on-read, which writes delete files; leave the "
                "strategy unset for copy-on-write"
            )
    return None


def approximate_columns(schema: Any) -> List[str]:
    """Names of float and double columns in a Spark schema (top level)."""
    return [
        field.name for field in schema.fields
        if field.dataType.typeName() in {"float", "double"}
    ]


def check_exact_numbers(frame: Any, target: Any, index: int) -> None:
    if "exact-numbers" not in target.guarantees:
        return
    approximate = approximate_columns(frame.schema)
    if approximate:
        raise ResolutionError([ValidationError(
            ErrorCode.GUARANTEE_NOT_MET,
            pointer("pipeline", "targets", index, "guarantees"),
            "Target {!r} asks for 'exact-numbers' and the pipeline does not deliver it: {} "
            "{} approximate; declare them decimal(p,s) in the source contract or cast them "
            "before this target.".format(
                target.block, ", ".join(approximate), "is" if len(approximate) == 1 else "are"
            ),
            {"guarantee": "exact-numbers", "columns": approximate},
        )])
