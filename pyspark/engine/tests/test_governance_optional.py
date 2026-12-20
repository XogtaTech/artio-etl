"""Governance evidence uses only the contract defined in this repository.

`xogtatech-governance-bindings` was an optional extra that no index
publishes; a package of that name from a public index would be anybody's
code. Nothing may import it, even when a module of that name is importable.
"""

import importlib.util
import sys
import types
from pathlib import Path

from etl_engine import governance, governance_contract


def test_an_importable_impostor_is_never_used(monkeypatch):
    impostor = types.ModuleType("xogtatech_governance")
    for name in ("Artifact", "BUNDLE_SCHEMA_VERSION", "Bundle", "Context",
                 "DatasetVersion", "EvidenceEvent", "parse_context"):
        setattr(impostor, name, object())
    monkeypatch.setitem(sys.modules, "xogtatech_governance", impostor)

    # A fresh copy of the module, loaded while the impostor is importable; the
    # module the rest of the suite uses is left alone.
    spec = importlib.util.spec_from_file_location("etl_engine._governance_probe", governance.__file__)
    probe = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(probe)

    assert probe.parse_context is governance_contract.parse_context
    assert probe.Bundle is governance_contract.Bundle
    assert probe.Context is governance_contract.Context


def test_no_source_or_extra_names_the_bindings():
    engine = Path(__file__).resolve().parents[1]
    assert "governance-bindings" not in (engine / "pyproject.toml").read_text(encoding="utf-8")
    for source in (engine / "src").rglob("*.py"):
        assert "xogtatech_governance" not in source.read_text(encoding="utf-8"), source
