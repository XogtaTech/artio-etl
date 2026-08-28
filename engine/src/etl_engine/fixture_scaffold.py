"""Generate local dry-run fixture skeletons from a validated pipeline."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Tuple

from etl_engine.models import PipelineDefinition


class FixtureScaffoldError(ValueError):
    """The fixture bundle cannot be generated without losing information."""


def scaffold_fixtures(
    pipeline: PipelineDefinition,
    output_dir: Path,
    *,
    force: bool = False,
) -> Tuple[Path, ...]:
    """Write one deterministic schema and empty rows file per source block."""
    output_dir = Path(output_dir)
    missing = [block.name for block in pipeline.blocks if not block.columns]
    if missing:
        raise FixtureScaffoldError(
            "source blocks must declare columns before fixtures can be scaffolded: {}".format(
                ", ".join(sorted(missing))
            )
        )

    planned = []
    for block in pipeline.blocks:
        schema_path = output_dir / "{}.schema.json".format(block.name)
        rows_path = output_dir / "{}.rows.json".format(block.name)
        planned.extend((schema_path, rows_path))
    existing = [path for path in planned if path.exists()]
    if existing and not force:
        raise FixtureScaffoldError(
            "refusing to overwrite existing fixtures: {} (use --force)".format(
                ", ".join(path.name for path in existing)
            )
        )

    output_dir.mkdir(parents=True, exist_ok=True)
    written = []
    for block in pipeline.blocks:
        schema = {
            "columns": [
                {"name": column.name, "type": column.data_type}
                for column in block.columns
            ]
        }
        schema_path = output_dir / "{}.schema.json".format(block.name)
        rows_path = output_dir / "{}.rows.json".format(block.name)
        _write_json(schema_path, schema)
        _write_json(rows_path, [])
        written.extend((schema_path, rows_path))
    return tuple(written)


def _write_json(path: Path, document) -> None:
    path.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")