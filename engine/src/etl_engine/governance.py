"""Transport-neutral Raaga governance evidence for one engine run.

The engine writes evidence to a local handoff file and never needs a Raaga
endpoint or credential. A trusted-side collector can register each payload with
Raaga after the run, including when execution happened in an isolated zone.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Optional

from etl_engine.lineage import LineageContext, events_for_manifest
from etl_engine.lineage_sinks import fingerprint
from etl_engine.models import PipelineDefinition

BUNDLE_SCHEMA_VERSION = "1.1.0"
DEFAULT_RETENTION_CLASS = "audit-7y"
DEFAULT_CLASSIFICATION = "INTERNAL"


@dataclass(frozen=True, slots=True)
class RaagaContext:
    tenant_id: str
    project_id: str
    dataset_id: str
    correlation_id: str
    environment_id: str
    identity_audit_handle: str
    component_version: str
    definition_version: str
    causation_id: Optional[str] = None
    trace_id: Optional[str] = None
    retention_class: str = DEFAULT_RETENTION_CLASS
    classification: str = DEFAULT_CLASSIFICATION

    @classmethod
    def from_dict(cls, document: Mapping[str, Any]) -> "RaagaContext":
        required = (
            "tenant_id",
            "project_id",
            "dataset_id",
            "correlation_id",
            "environment_id",
            "identity_audit_handle",
            "component_version",
            "definition_version",
        )
        missing = [
            name for name in required
            if not isinstance(document.get(name), str) or not document[name].strip()
        ]
        if missing:
            raise ValueError("Raaga context requires {}".format(", ".join(missing)))

        optional = {}
        for name in ("causation_id", "trace_id"):
            value = document.get(name)
            if value is not None:
                if not isinstance(value, str) or not value.strip():
                    raise ValueError("Raaga context {} must be a non-empty string".format(name))
                optional[name] = value

        return cls(
            **{name: document[name] for name in required},
            **optional,
            retention_class=document.get("retention_class") or DEFAULT_RETENTION_CLASS,
            classification=document.get("classification") or DEFAULT_CLASSIFICATION,
        )


def load_context(path: Path) -> RaagaContext:
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError("cannot read Raaga context {}: {}".format(path, error)) from error
    if not isinstance(document, dict):
        raise ValueError("Raaga context must be a JSON object")
    return RaagaContext.from_dict(document)


def write_evidence(
    path: Path,
    context: RaagaContext,
    pipeline: PipelineDefinition,
    manifest: Mapping[str, Any],
    lineage_context: Optional[LineageContext] = None,
    manifest_path: Optional[Path] = None,
) -> Mapping[str, Any]:
    """Write API-ready Raaga records and OpenLineage events for a terminal run."""
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)

    if manifest_path is None:
        manifest_path = destination.parent / "manifests" / "{}.json".format(manifest["runId"])
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        manifest_path.write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )

    supplied_lineage = lineage_context or LineageContext()
    raaga_lineage = LineageContext(
        namespace="urn:xogta:job:{}:{}".format(context.tenant_id, context.project_id),
        repository=supplied_lineage.repository,
        path=supplied_lineage.path,
        commit_sha=supplied_lineage.commit_sha,
        connections=supplied_lineage.connections,
    )
    events = events_for_manifest(pipeline, manifest, raaga_lineage)
    schema_fingerprint = fingerprint(events[0])
    artifact = _manifest_artifact(context, manifest, manifest_path, schema_fingerprint)
    dataset_version_id = "{}:dataset".format(manifest["runId"])
    succeeded = manifest.get("status") == "succeeded"

    dataset_versions = []
    if succeeded:
        dataset_versions.append({
            "dataset_version_id": dataset_version_id,
            "tenant_id": context.tenant_id,
            "producer_run_id": manifest["runId"],
            "schema_fingerprint": schema_fingerprint,
            "definition_version": context.definition_version,
            "created_at": manifest["finishedAt"],
        })

    evidence_event = {
        "event_id": "{}:transform".format(manifest["runId"]),
        "tenant_id": context.tenant_id,
        "correlation_id": context.correlation_id,
        "component_name": "etl-engine",
        "component_version": context.component_version,
        "native_run_id": manifest["runId"],
        "environment_id": context.environment_id,
        "identity_audit_handle": context.identity_audit_handle,
        "operation_type": "TRANSFORM",
        "status": _evidence_status(manifest.get("status")),
        "input_artifact_ids": [],
        "output_artifact_ids": [artifact["artifact_id"]],
        "consumed_dataset_version_ids": [],
        "produced_dataset_version_ids": [dataset_version_id] if succeeded else [],
        "native_manifest_artifact_id": artifact["artifact_id"],
        "occurred_at": manifest["finishedAt"],
    }
    for name in ("causation_id", "trace_id"):
        value = getattr(context, name)
        if value:
            evidence_event[name] = value
    if manifest.get("status") == "failed":
        error = manifest.get("error") or {}
        evidence_event.update({
            "error_code": error.get("code", "ETL_ENGINE_RUN_FAILED"),
            "error_category": error.get("stage", "runtime").upper(),
            "retryable": bool(error.get("retryable", False)),
        })

    bundle = {
        "schema_version": BUNDLE_SCHEMA_VERSION,
        "project_id": context.project_id,
        "dataset_id": context.dataset_id,
        "native_run_id": manifest["runId"],
        "artifacts": [artifact],
        "dataset_versions": dataset_versions,
        "evidence_events": [evidence_event],
        "openlineage_events": events,
    }
    destination.write_text(json.dumps(bundle, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return bundle


def _manifest_artifact(
    context: RaagaContext,
    manifest: Mapping[str, Any],
    path: Path,
    schema_fingerprint: str,
) -> dict:
    payload = path.read_bytes()
    return {
        "artifact_id": "{}:run-manifest".format(manifest["runId"]),
        "tenant_id": context.tenant_id,
        "kind": "run_manifest",
        "uri": path.resolve().as_uri(),
        "media_type": "application/json",
        "digest_algorithm": "SHA256",
        "digest_value": hashlib.sha256(payload).hexdigest(),
        "producer_run_id": manifest["runId"],
        "retention_class": context.retention_class,
        "created_at": manifest["finishedAt"],
        "size_bytes": len(payload),
        "schema_fingerprint": schema_fingerprint,
        "classification": context.classification,
    }


def _evidence_status(status: Any) -> str:
    return {
        "succeeded": "SUCCEEDED",
        "failed": "FAILED",
        "cancelled": "CANCELLED",
    }.get(status, "FAILED")
