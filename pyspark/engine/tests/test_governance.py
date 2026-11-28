"""Artio Orchestra evidence stays transport-neutral and reuses native lineage."""

import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

pytest.importorskip(
    "xogtatech_governance",
    reason="xogtatech-governance-bindings is private and not installed; see test_governance_optional.py",
)

from etl_engine.errors import ErrorCode, RuntimeExecutionError, ValidationError
from etl_engine.governance import ArtioOrchestraContext, load_context, write_evidence
from etl_engine.interpreter.execute import ExecutionResult, StageResult
from etl_engine.lineage import LineageContext
from etl_engine.manifest import RunContext, build_manifest
from etl_engine.models import parse_pipeline

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ARTIO_ROOT = Path(__file__).resolve().parents[3]
RUN_ID = "01924f1e-6d7b-7c3a-9f21-6b1f2c3d4e5f"
START = datetime(2026, 8, 1, 10, 0, tzinfo=timezone.utc)
END = START + timedelta(minutes=1)


def pipeline():
    document = json.loads(
        (ARTIO_ROOT / "examples/customer_dim_load.pipeline.json").read_text()
    )
    return parse_pipeline(document)


def artio_orchestra_context() -> ArtioOrchestraContext:
    return ArtioOrchestraContext(
        tenant_id="xogta",
        project_id="finance",
        dataset_id="gold.customer_dim",
        correlation_id="correlation-1",
        causation_id="dispatch-1",
        trace_id="trace-1",
        environment_id="onprem-prod",
        identity_audit_handle="sha256:identity",
        component_version="0.1.0",
        container_image_digest="sha256:" + "a" * 64,
        definition_version="git:abc123",
    )


def run_context() -> RunContext:
    return RunContext(
        pipeline_name="customer_dim_load",
        commit_sha="abc123def4567890",
        path="pipelines/customer.json",
        ref="main",
    )


def successful_manifest():
    execution = ExecutionResult(
        pipeline_name="customer_dim_load",
        status="succeeded",
        stages=(
            StageResult(
                "df_cust_acct -> gold.customer_dim",
                "target",
                "succeeded",
                1.0,
                rows_written=2,
            ),
        ),
    )
    return build_manifest(
        run_context(), pipeline(), execution, run_id=RUN_ID,
        started_at=START, finished_at=END,
    )


def test_success_bundle_contains_api_ready_governance_and_native_lineage(tmp_path: Path) -> None:
    output = tmp_path / "handoff" / "evidence.json"

    bundle = write_evidence(
        output,
        artio_orchestra_context(),
        pipeline(),
        successful_manifest(),
        LineageContext(repository="https://bitbucket.org/xogtatech/pipelines"),
    )

    assert json.loads(output.read_text()) == bundle
    assert bundle["schema_version"] == "1.1.0"
    assert bundle["project_id"] == "finance"
    assert len(bundle["dataset_versions"]) == 1
    assert bundle["evidence_events"][0]["operation_type"] == "TRANSFORM"
    assert bundle["evidence_events"][0]["status"] == "SUCCEEDED"
    assert bundle["evidence_events"][0]["container_image_digest"] == "sha256:" + "a" * 64
    assert [event["eventType"] for event in bundle["openlineage_events"]] == [
        "START", "COMPLETE",
    ]
    assert {
        event["job"]["namespace"] for event in bundle["openlineage_events"]
    } == {"urn:xogta:job:xogta:finance"}

    artifact = bundle["artifacts"][0]
    manifest_path = Path(artifact["uri"].removeprefix("file://"))
    assert manifest_path.exists()
    assert artifact["digest_value"] == hashlib.sha256(manifest_path.read_bytes()).hexdigest()


def test_failed_run_produces_failure_evidence_but_no_dataset_version(tmp_path: Path) -> None:
    failure = RuntimeExecutionError([
        ValidationError(
            ErrorCode.TARGET_WRITE_FAILED,
            "/pipeline/targets/0",
            "catalog unavailable",
        )
    ])
    manifest = build_manifest(
        run_context(), pipeline(), failure=failure, run_id=RUN_ID,
        started_at=START, finished_at=END,
    )

    bundle = write_evidence(tmp_path / "evidence.json", artio_orchestra_context(), pipeline(), manifest)

    event = bundle["evidence_events"][0]
    assert bundle["dataset_versions"] == []
    assert event["status"] == "FAILED"
    assert event["error_code"] == "TARGET_WRITE_FAILED"
    assert event["retryable"] is False
    assert bundle["openlineage_events"][-1]["eventType"] == "FAIL"


def test_context_loader_requires_artio_orchestra_audit_identity(tmp_path: Path) -> None:
    path = tmp_path / "context.json"
    path.write_text(json.dumps({"tenant_id": "xogta"}))

    try:
        load_context(path)
    except ValueError as error:
        assert "identity_audit_handle" in str(error)
    else:
        raise AssertionError("incomplete Artio Orchestra context was accepted")
