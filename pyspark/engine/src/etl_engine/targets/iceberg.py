"""Metadata-only bindings for committed Iceberg snapshots."""

from typing import Any, Dict


def supports_snapshot_metadata(spark: Any, table: str) -> bool:
    """Return whether the existing table exposes Iceberg snapshot metadata."""
    try:
        spark.sql(
            "SELECT snapshot_id FROM {}.`snapshots` LIMIT 0".format(table)  # nosec B608 -- identifiers are validated by qualified_name()/IDENTIFIER_PART and quoted
        ).collect()
    except Exception:  # noqa: BLE001 - capability probe across Spark catalogs
        return False
    return True


def committed_snapshot(spark: Any, table: str) -> Dict[str, Any]:
    rows = spark.sql(
        "SELECT snapshot_id, manifest_list FROM {}.`snapshots` "  # nosec B608 -- identifiers are validated by qualified_name()/IDENTIFIER_PART and quoted
        "ORDER BY committed_at DESC LIMIT 1".format(table)
    ).collect()
    if not rows:
        raise RuntimeError("Iceberg table {} has no committed snapshot".format(table))
    row = rows[0]
    values = row.asDict(recursive=False) if hasattr(row, "asDict") else {
        "snapshot_id": row[0],
        "manifest_list": row[1],
    }
    snapshot_id = values.get("snapshot_id")
    manifest_list = values.get("manifest_list")
    if snapshot_id is None or not manifest_list:
        raise RuntimeError("Iceberg snapshot metadata is incomplete for {}".format(table))
    return {
        "snapshotId": snapshot_id,
        "manifestListPath": str(manifest_list),
    }


def committed_snapshot_evidence(spark: Any, table: str) -> Dict[str, Any]:
    """Collect post-commit evidence without turning a durable write into failure."""
    try:
        return committed_snapshot(spark, table)
    except Exception:  # noqa: BLE001 - the target commit has already succeeded
        return {"snapshotEvidenceStatus": "UNAVAILABLE"}