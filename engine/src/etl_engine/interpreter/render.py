"""Stable plan output (blueprint §7.4).

Plan JSON is a public artifact: it is the golden file in CI, the thing an
operator reads when a run surprises them, and the diff a reviewer looks at on a
pipeline pull request. That imposes three rules.

* **Nothing varies between runs.** No timestamps, no dictionary iteration order,
  no set ordering. The same definition at the same commit renders byte-for-byte
  identically, so a diff means something changed.
* **Nothing secret appears.** The plan names dataframes, catalogs and tables. It
  never carries connection details, reader options, or SQL — a rendered SQL
  string would contain substituted parameter values, and this file is printed
  into CI logs.
* **Arrays stay in declaration order**, because that is the order the author
  wrote and the order the executor uses.
"""

from __future__ import annotations

import json
from typing import Any, Dict, Mapping, Optional, Sequence

from etl_engine.errors import ValidationError
from etl_engine.interpreter.plan import ExecutionPlan

PLAN_FORMAT_VERSION = "1.0"


def plan_document(
    plan: ExecutionPlan,
    pipeline_version: str,
    commit_sha: Optional[str] = None,
    warnings: Sequence[ValidationError] = (),
    schema_version: str = "1.0",
) -> Dict[str, Any]:
    """Build the plan document. Keys are sorted at serialisation, not here."""
    return {
        "planFormatVersion": PLAN_FORMAT_VERSION,
        "pipeline": plan.pipeline_name,
        "pipelineVersion": pipeline_version,
        "schemaVersion": schema_version,
        "commitSha": commit_sha,
        "nodes": [
            {
                "name": node.name,
                "kind": node.kind,
                "dependencies": list(node.dependencies),
                "consumerCount": node.consumer_count,
                "cache": node.cache,
                "cacheReason": node.cache_reason,
                **_guard_fields(node),
            }
            for node in plan.nodes
        ],
        "targets": [
            {
                "block": target.block,
                "format": target.format,
                "catalog": target.catalog,
                "table": target.table,
                "mode": target.mode,
                **_guard_fields(target),
            }
            for target in plan.targets
        ],
        "warnings": [warning.to_dict() for warning in warnings],
    }


def _guard_fields(entry: Any) -> Dict[str, Any]:
    """Guard state, emitted only for guarded entries.

    Absent keys keep an unguarded pipeline's plan byte-identical to what it
    rendered before guards existed, so adding the feature does not rewrite every
    golden file in the repository.

    The literal shown is the one written in the pipeline document, never a
    supplied parameter value — the plan is printed into CI logs.
    """
    # Skipped without a guard of its own means an input was ruled out, which the
    # plan has to show or the node looks like it will run.
    if entry.guard is None and not entry.skipped and not entry.conditional:
        return {}
    fields: Dict[str, Any] = {
        "skipped": entry.skipped,
        "skipReason": entry.skip_reason,
        # True when the guard is still open: a rowCount guard, or a parameter
        # guard on a plan built without values. The executor settles it.
        "conditional": entry.conditional,
    }
    if entry.guard is not None:
        fields["guard"] = entry.guard.describe()
    return fields


def _guard_note(entry: Any) -> str:
    """One suffix saying whether this line will run, and why."""
    if entry.skipped:
        return " [SKIPPED: {}]".format(entry.skip_reason or "guard not met")
    if entry.conditional and entry.guard is not None:
        return " [conditional: {}]".format(entry.guard.describe())
    if entry.guard is not None:
        return " [guard met: {}]".format(entry.guard.describe())
    return ""


def render_plan_json(
    plan: ExecutionPlan,
    pipeline_version: str,
    commit_sha: Optional[str] = None,
    warnings: Sequence[ValidationError] = (),
    schema_version: str = "1.0",
) -> str:
    """Serialise deterministically: sorted keys, fixed indent, trailing newline."""
    document = plan_document(plan, pipeline_version, commit_sha, warnings, schema_version)
    return json.dumps(document, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def render_plan_text(
    plan: ExecutionPlan,
    pipeline_version: str,
    commit_sha: Optional[str] = None,
    warnings: Sequence[ValidationError] = (),
) -> str:
    """Human-readable rendering for terminal use.

    Execution order is the point, so nodes are listed in it and each line shows
    why a dataframe is cached rather than leaving the reader to infer it.
    """
    lines = [
        "pipeline: {}".format(plan.pipeline_name),
        "version: {}".format(pipeline_version),
        "commit: {}".format(commit_sha or "(not pinned)"),
        "",
        "execution order:",
    ]
    for position, node in enumerate(plan.nodes, start=1):
        inputs = ", ".join(node.dependencies) if node.dependencies else "-"
        cache = " [cached: {}]".format(node.cache_reason) if node.cache else ""
        lines.append(
            "  {}. {} ({}) <- {} | consumers: {}{}{}".format(
                position, node.name, node.kind, inputs, node.consumer_count, cache,
                _guard_note(node),
            )
        )

    lines.extend(["", "targets:"])
    for target in plan.targets:
        lines.append(
            "  {} -> {}.{} ({}, {}){}".format(
                target.block, target.catalog, target.table, target.format, target.mode,
                _guard_note(target),
            )
        )

    if warnings:
        lines.extend(["", "warnings:"])
        for warning in warnings:
            lines.append("  {} {}".format(warning.path or "/", warning.message))

    return "\n".join(lines) + "\n"
