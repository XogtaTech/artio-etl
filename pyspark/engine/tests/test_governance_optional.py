"""Without the private governance bindings the engine still imports and says so on use."""

import pytest

from etl_engine import governance


@pytest.mark.skipif(governance.GOVERNANCE_AVAILABLE, reason="bindings installed")
def test_evidence_without_bindings_fails_by_name(tmp_path):
    path = tmp_path / "context.json"
    path.write_text("{}")
    with pytest.raises(governance.GovernanceUnavailable, match="xogtatech-governance-bindings"):
        governance.load_context(path)
    # A ValueError, so the CLI reports it as a usage problem rather than a crash.
    assert issubclass(governance.GovernanceUnavailable, ValueError)
