"""Bounded, replay-identifiable backfill requests."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone


def _utc_timestamp(value: str, label: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError("{} must be an ISO-8601 timestamp".format(label)) from error
    if parsed.tzinfo is None:
        raise ValueError("{} must include an explicit UTC offset".format(label))
    return parsed.astimezone(timezone.utc)


@dataclass(frozen=True, slots=True)
class BackfillRequest:
    pipeline: str
    commit_sha: str
    start: datetime
    end: datetime
    max_duration: timedelta

    @staticmethod
    def parse(
        pipeline: str,
        commit_sha: str,
        start: str,
        end: str,
        max_hours: float,
    ) -> "BackfillRequest":
        if max_hours <= 0:
            raise ValueError("backfill maximum hours must be positive")
        request = BackfillRequest(
            pipeline=pipeline,
            commit_sha=commit_sha,
            start=_utc_timestamp(start, "backfill start"),
            end=_utc_timestamp(end, "backfill end"),
            max_duration=timedelta(hours=max_hours),
        )
        if request.end <= request.start:
            raise ValueError("backfill end must be after start")
        if request.end - request.start > request.max_duration:
            raise ValueError(
                "backfill window is {:.1f} hours; maximum is {:.1f}".format(
                    (request.end - request.start).total_seconds() / 3600,
                    max_hours,
                )
            )
        return request

    @property
    def identity(self) -> str:
        canonical = json.dumps(
            {
                "commit": self.commit_sha,
                "end": self.end.isoformat(),
                "pipeline": self.pipeline,
                "start": self.start.isoformat(),
            },
            separators=(",", ":"),
            sort_keys=True,
        )
        return "backfill-" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    def parameters(self, start_parameter: str, end_parameter: str) -> dict:
        if not start_parameter or not end_parameter or start_parameter == end_parameter:
            raise ValueError("backfill start and end parameter names must be distinct")
        return {
            start_parameter: self.start.isoformat().replace("+00:00", "Z"),
            end_parameter: self.end.isoformat().replace("+00:00", "Z"),
        }