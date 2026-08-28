from datetime import timedelta

import pytest

from etl_engine.backfill import BackfillRequest


def request(start="2026-08-01T00:00:00Z", end="2026-08-02T00:00:00Z"):
    return BackfillRequest.parse("orders", "abc123", start, end, 48)


def test_same_bounded_window_has_stable_identity_and_parameters() -> None:
    first = request()
    replay = request(start="2026-07-31T20:00:00-04:00")

    assert first.identity == replay.identity
    assert first.identity.startswith("backfill-")
    assert first.parameters("window_start", "window_end") == {
        "window_start": "2026-08-01T00:00:00Z",
        "window_end": "2026-08-02T00:00:00Z",
    }


@pytest.mark.parametrize(
    ("start", "end", "message"),
    (
        ("2026-08-02T00:00:00Z", "2026-08-01T00:00:00Z", "after start"),
        ("2026-08-01T00:00:00", "2026-08-02T00:00:00Z", "UTC offset"),
        ("not-a-time", "2026-08-02T00:00:00Z", "ISO-8601"),
    ),
)
def test_invalid_windows_are_rejected(start, end, message) -> None:
    with pytest.raises(ValueError, match=message):
        request(start, end)


def test_window_cannot_exceed_operator_bound() -> None:
    with pytest.raises(ValueError, match="maximum"):
        BackfillRequest.parse(
            "orders", "abc123", "2026-08-01T00:00:00Z", "2026-08-04T00:00:00Z", 48
        )


def test_request_records_bound_as_duration() -> None:
    assert request().max_duration == timedelta(hours=48)