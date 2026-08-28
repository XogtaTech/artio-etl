from etl_engine.targets.iceberg import (
    committed_snapshot_evidence,
    supports_snapshot_metadata,
)


class FailingSpark:
    def sql(self, _statement):
        raise RuntimeError("metadata relation is unavailable")


def test_non_iceberg_table_does_not_support_snapshot_metadata() -> None:
    assert not supports_snapshot_metadata(FailingSpark(), "`spark_catalog`.`db`.`table`")


def test_post_commit_metadata_failure_does_not_fail_the_write() -> None:
    assert committed_snapshot_evidence(FailingSpark(), "table") == {
        "snapshotEvidenceStatus": "UNAVAILABLE"
    }