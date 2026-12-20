"""The Artio Orchestra governance contract, defined in this repository.

The engine's evidence file is read by Artio Orchestra's bundle importer
(artio-orchestra master/governance_bundle.py and governance.py), and the
context file it reads is written by the Orchestra agent
(agent/governance.py). These types are those two shapes and nothing more.
No package from an index stands in for them: a name there that nobody
publishes is one anybody could.
"""

from __future__ import annotations

import re
from dataclasses import MISSING, asdict, dataclass, field, fields
from typing import Any, List, Mapping, Optional

# Orchestra accepts any 1.x bundle.
BUNDLE_SCHEMA_VERSION = "1.1.0"

_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")


@dataclass(frozen=True)
class Context:
    """What the Orchestra agent hands a run in --artio-orchestra-context."""

    tenant_id: str
    project_id: str
    dataset_id: str
    correlation_id: str
    environment_id: str
    identity_audit_handle: str
    component_version: str
    container_image_digest: str
    definition_version: str
    causation_id: Optional[str] = None
    trace_id: Optional[str] = None
    schedule_instance_id: Optional[str] = None
    attempt_id: Optional[str] = None
    attempt_number: Optional[int] = None
    parent_attempt_id: Optional[str] = None
    retention_class: str = "audit-7y"
    classification: str = "INTERNAL"


_REQUIRED = tuple(f.name for f in fields(Context) if f.default is MISSING and f.default_factory is MISSING)


def parse_context(document: Mapping[str, Any]) -> Context:
    """Check a context document the way the agent writes it and build a Context."""
    missing = [name for name in _REQUIRED
               if not isinstance(document.get(name), str) or not document[name].strip()]
    if missing:
        raise ValueError("Artio Orchestra context requires {}".format(", ".join(missing)))
    if _DIGEST.fullmatch(document["container_image_digest"]) is None:
        raise ValueError(
            "Artio Orchestra context container_image_digest must be sha256:<64 lowercase hex>"
        )
    values = {}
    for item in fields(Context):
        if item.name not in document or document[item.name] is None:
            continue
        value = document[item.name]
        if item.name == "attempt_number":
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError("Artio Orchestra context attempt_number must be a positive integer")
        elif not isinstance(value, str):
            raise ValueError("Artio Orchestra context {} must be a string".format(item.name))
        values[item.name] = value
    return Context(**values)


@dataclass(frozen=True)
class Artifact:
    artifact_id: str
    tenant_id: str
    kind: str
    uri: str
    media_type: str
    digest_algorithm: str
    digest_value: str
    producer_run_id: str
    retention_class: str
    created_at: str
    size_bytes: Optional[int] = None
    schema_fingerprint: Optional[str] = None
    classification: str = "INTERNAL"


@dataclass(frozen=True)
class DatasetVersion:
    dataset_version_id: str
    tenant_id: str
    producer_run_id: str
    schema_fingerprint: str
    definition_version: str
    created_at: str
    source_window_start: Optional[str] = None
    source_window_end: Optional[str] = None


@dataclass(frozen=True)
class EvidenceEvent:
    event_id: str
    tenant_id: str
    correlation_id: str
    component_name: str
    component_version: str
    container_image_digest: str
    native_run_id: str
    environment_id: str
    identity_audit_handle: str
    operation_type: str
    status: str
    occurred_at: str
    schedule_instance_id: Optional[str] = None
    attempt_id: Optional[str] = None
    attempt_number: Optional[int] = None
    parent_attempt_id: Optional[str] = None
    input_artifact_ids: List[str] = field(default_factory=list)
    output_artifact_ids: List[str] = field(default_factory=list)
    consumed_dataset_version_ids: List[str] = field(default_factory=list)
    produced_dataset_version_ids: List[str] = field(default_factory=list)
    causation_id: Optional[str] = None
    trace_id: Optional[str] = None
    native_manifest_artifact_id: Optional[str] = None
    error_code: Optional[str] = None
    error_category: Optional[str] = None
    retryable: Optional[bool] = None


@dataclass(frozen=True)
class Bundle:
    schema_version: str
    project_id: str
    dataset_id: str
    native_run_id: str
    artifacts: List[Artifact] = field(default_factory=list)
    dataset_versions: List[DatasetVersion] = field(default_factory=list)
    evidence_events: List[EvidenceEvent] = field(default_factory=list)
    openlineage_events: List[Mapping[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict:
        document = asdict(self)
        document["openlineage_events"] = [dict(event) for event in self.openlineage_events]
        return document
