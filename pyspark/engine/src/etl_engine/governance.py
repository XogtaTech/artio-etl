"""Transport-neutral Artio Orchestra governance evidence for one engine run.

The engine writes evidence to a local handoff file and never needs a Artio Orchestra
endpoint or credential. A trusted-side collector can register each payload with
Artio Orchestra after the run, including when execution happened in an isolated zone.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Mapping, Optional

try:
    from xogtatech_governance import (
        Artifact,
        BUNDLE_SCHEMA_VERSION,
        Bundle,
        Context,
        DatasetVersion,
        EvidenceEvent,
        parse_context,
    )

    GOVERNANCE_AVAILABLE = True
except ImportError:  # pragma: no cover - exercised only where the package is absent
    # xogtatech-governance-bindings is a private package that is not on PyPI and
    # was not on the machine this engine was integrated on. The evidence file is
    # a Artio Orchestra contract, so there is no honest fallback: its shapes are the
    # package's to define. Everything else in the engine works without it; only
    # `--artio-orchestra-context` / `--governance-evidence` need it, and they say so.
    GOVERNANCE_AVAILABLE = False
    Artifact = BUNDLE_SCHEMA_VERSION = Bundle = Context = DatasetVersion = EvidenceEvent = None  # type: ignore
    parse_context = None  # type: ignore


class GovernanceUnavailable(ValueError):
    """Raised when Artio Orchestra evidence is requested without the bindings installed."""


def _require_bindings() -> None:
    if not GOVERNANCE_AVAILABLE:
        raise GovernanceUnavailable(
            "Artio Orchestra governance evidence needs the private package "
            "xogtatech-governance-bindings==1.1.0 (pip install 'etl-engine[governance]' "
            "from the XogtaTech index); it is not installed."
        )


from etl_engine.lineage import LineageContext, events_for_manifest
from etl_engine.lineage_sinks import fingerprint
from etl_engine.models import PipelineDefinition

ArtioOrchestraContext = Context  # None when the bindings are absent


def load_context(path: Path) -> ArtioOrchestraContext:
    _require_bindings()
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError("cannot read Artio Orchestra context {}: {}".format(path, error)) from error
    if not isinstance(document, dict):
        raise ValueError("Artio Orchestra context must be a JSON object")
    return parse_context(document)


def write_evidence(
    path: Path,
    context: ArtioOrchestraContext,
    pipeline: PipelineDefinition,
    manifest: Mapping[str, Any],
    lineage_context: Optional[LineageContext] = None,
    manifest_path: Optional[Path] = None,
) -> Mapping[str, Any]:
    """Write API-ready Artio Orchestra records and OpenLineage events for a terminal run."""
    _require_bindings()
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)

    if manifest_path is None:
        manifest_path = destination.parent / "manifests" / "{}.json".format(manifest["runId"])
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        manifest_path.write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )

    supplied_lineage = lineage_context or LineageContext()
    artio_orchestra_lineage = LineageContext(
        namespace="urn:xogta:job:{}:{}".format(context.tenant_id, context.project_id),
        repository=supplied_lineage.repository,
        path=supplied_lineage.path,
        commit_sha=supplied_lineage.commit_sha,
        connections=supplied_lineage.connections,
    )
    events = events_for_manifest(pipeline, manifest, artio_orchestra_lineage)
    schema_fingerprint = fingerprint(events[0])
    artifact = _manifest_artifact(context, manifest, manifest_path, schema_fingerprint)
    dataset_version_id = "{}:dataset".format(manifest["runId"])
    succeeded = manifest.get("status") == "succeeded"

    dataset_versions = []
    if succeeded:
        dataset_versions.append(DatasetVersion(
            dataset_version_id=dataset_version_id,
            tenant_id=context.tenant_id,
            producer_run_id=manifest["runId"],
            schema_fingerprint=schema_fingerprint,
            definition_version=context.definition_version,
            created_at=manifest["finishedAt"],
        ))

    error = manifest.get("error") or {}
    failed = manifest.get("status") == "failed"
    evidence_event = EvidenceEvent(
        event_id="{}:transform".format(manifest["runId"]),
        tenant_id=context.tenant_id,
        correlation_id=context.correlation_id,
        component_name="etl-engine",
        component_version=context.component_version,
        container_image_digest=context.container_image_digest,
        native_run_id=manifest["runId"],
        environment_id=context.environment_id,
        schedule_instance_id=context.schedule_instance_id,
        attempt_id=context.attempt_id,
        attempt_number=context.attempt_number,
        parent_attempt_id=context.parent_attempt_id,
        identity_audit_handle=context.identity_audit_handle,
        operation_type="TRANSFORM",
        status=_evidence_status(manifest.get("status")),
        input_artifact_ids=[],
        output_artifact_ids=[artifact.artifact_id],
        consumed_dataset_version_ids=[],
        produced_dataset_version_ids=[dataset_version_id] if succeeded else [],
        occurred_at=manifest["finishedAt"],
        causation_id=context.causation_id,
        trace_id=context.trace_id,
        native_manifest_artifact_id=artifact.artifact_id,
        error_code=error.get("code", "ETL_ENGINE_RUN_FAILED") if failed else None,
        error_category=error.get("stage", "runtime").upper() if failed else None,
        retryable=bool(error.get("retryable", False)) if failed else None,
    )

    bundle = Bundle(
        schema_version=BUNDLE_SCHEMA_VERSION,
        project_id=context.project_id,
        dataset_id=context.dataset_id,
        native_run_id=manifest["runId"],
        artifacts=[artifact],
        dataset_versions=dataset_versions,
        evidence_events=[evidence_event],
        openlineage_events=events,
    ).to_dict()
    destination.write_text(json.dumps(bundle, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return bundle


def _manifest_artifact(
    context: ArtioOrchestraContext,
    manifest: Mapping[str, Any],
    path: Path,
    schema_fingerprint: str,
) -> Artifact:
    payload = path.read_bytes()
    return Artifact(
        artifact_id="{}:run-manifest".format(manifest["runId"]),
        tenant_id=context.tenant_id,
        kind="run_manifest",
        uri=path.resolve().as_uri(),
        media_type="application/json",
        digest_algorithm="SHA256",
        digest_value=hashlib.sha256(payload).hexdigest(),
        producer_run_id=manifest["runId"],
        retention_class=context.retention_class,
        created_at=manifest["finishedAt"],
        size_bytes=len(payload),
        schema_fingerprint=schema_fingerprint,
        classification=context.classification,
    )


def _evidence_status(status: Any) -> str:
    return {
        "succeeded": "SUCCEEDED",
        "failed": "FAILED",
        "cancelled": "CANCELLED",
    }.get(status, "FAILED")
