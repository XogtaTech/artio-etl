"""Post-run Spark task-skew analysis from an uncompressed event log."""

from __future__ import annotations

import json
import statistics
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, Mapping, Tuple


class SkewReportError(ValueError):
    """A Spark event log could not be read or interpreted."""


@dataclass(frozen=True, slots=True)
class SkewPolicy:
    min_tasks: int = 4
    duration_ratio: float = 3.0
    duration_gap_ms: int = 1_000
    shuffle_ratio: float = 3.0
    min_shuffle_bytes: int = 64 * 1024 * 1024

    def __post_init__(self) -> None:
        if self.min_tasks < 2:
            raise ValueError("min_tasks must be at least 2")
        if self.duration_ratio <= 1 or self.shuffle_ratio <= 1:
            raise ValueError("skew ratios must be greater than 1")
        if self.duration_gap_ms < 0 or self.min_shuffle_bytes < 0:
            raise ValueError("skew noise floors cannot be negative")


@dataclass(frozen=True, slots=True)
class TaskSample:
    duration_ms: int
    shuffle_read_bytes: int


def analyze_event_log(path: Path, policy: SkewPolicy = SkewPolicy()) -> dict:
    """Return actionable skew findings from successful Spark task attempts."""
    stage_names: Dict[Tuple[int, int], str] = {}
    samples: Dict[Tuple[int, int], Dict[int, TaskSample]] = {}

    for event in _events(Path(path)):
        event_type = event.get("Event")
        if event_type == "SparkListenerStageSubmitted":
            info = event.get("Stage Info", {})
            key = (_integer(info, "Stage ID"), _integer(info, "Stage Attempt ID", 0))
            stage_names[key] = str(info.get("Stage Name") or "stage {}".format(key[0]))
        elif event_type == "SparkListenerTaskEnd" and _task_succeeded(event):
            key = (_integer(event, "Stage ID"), _integer(event, "Stage Attempt ID", 0))
            task_info = event.get("Task Info", {})
            task_index = _integer(task_info, "Index", _integer(task_info, "Task ID"))
            metrics = event.get("Task Metrics", {})
            duration = _integer(metrics, "Executor Run Time", _task_duration(task_info))
            samples.setdefault(key, {})[task_index] = TaskSample(
                duration_ms=max(0, duration),
                shuffle_read_bytes=_shuffle_read_bytes(metrics),
            )

    findings = []
    analyzed = 0
    for key in sorted(samples):
        tasks = tuple(samples[key].values())
        if len(tasks) < policy.min_tasks:
            continue
        analyzed += 1
        finding = _analyze_stage(key, stage_names.get(key), tasks, policy)
        if finding is not None:
            findings.append(finding)

    return {
        "reportVersion": "1.0",
        "stagesAnalyzed": analyzed,
        "skewedStages": findings,
    }


def _analyze_stage(key, name, tasks, policy: SkewPolicy):
    durations = [sample.duration_ms for sample in tasks]
    shuffle_reads = [sample.shuffle_read_bytes for sample in tasks]
    duration = _distribution(durations)
    shuffle = _distribution(shuffle_reads)

    duration_skew = (
        duration["maxToMedianRatio"] >= policy.duration_ratio
        and duration["max"] - duration["median"] >= policy.duration_gap_ms
    )
    shuffle_skew = (
        shuffle["maxToMedianRatio"] >= policy.shuffle_ratio
        and shuffle["max"] >= policy.min_shuffle_bytes
    )
    if not duration_skew and not shuffle_skew:
        return None

    signals = []
    hints = []
    if shuffle_skew:
        signals.append("shuffle-read-skew")
        hints.append(
            "Repartition on the join or grouping key; salt dominant keys when the key distribution is inherently uneven."
        )
        hints.append(
            "Keep Spark adaptive skew-join partition splitting enabled and review its threshold for this workload."
        )
    if duration_skew:
        signals.append("task-duration-skew")
        hints.append(
            "Inspect the slow partition for uneven input, expensive UDF work, or external I/O before adding executors."
        )

    return {
        "stageId": key[0],
        "stageAttemptId": key[1],
        "name": name or "stage {}".format(key[0]),
        "taskCount": len(tasks),
        "signals": signals,
        "durationMs": duration,
        "shuffleReadBytes": shuffle,
        "hints": hints,
    }


def _distribution(values):
    median = float(statistics.median(values))
    maximum = max(values)
    ratio = maximum / max(median, 1.0)
    return {
        "median": round(median, 3),
        "max": maximum,
        "maxToMedianRatio": round(ratio, 3),
    }


def _events(path: Path) -> Iterable[Mapping[str, object]]:
    if path.is_file():
        segments = (path,)
    elif path.is_dir():
        segments = tuple(
            candidate
            for candidate in sorted(path.rglob("events_*"))
            if candidate.is_file() and not candidate.name.startswith(".")
        )
        if not segments:
            raise SkewReportError("event-log directory contains no event segments: {}".format(path))
    else:
        raise SkewReportError("event log is not a readable file or directory: {}".format(path))

    try:
        for segment in segments:
            with segment.open("r", encoding="utf-8") as stream:
                for line_number, line in enumerate(stream, start=1):
                    if not line.strip():
                        continue
                    try:
                        event = json.loads(line)
                    except json.JSONDecodeError as failure:
                        raise SkewReportError(
                            "invalid JSON at {}:{}: {}".format(
                                segment, line_number, failure.msg
                            )
                        ) from failure
                    if not isinstance(event, dict):
                        raise SkewReportError(
                            "event at {}:{} must be a JSON object".format(
                                segment, line_number
                            )
                        )
                    yield event
    except OSError as failure:
        raise SkewReportError("cannot read event log {}: {}".format(path, failure)) from failure


def _task_succeeded(event: Mapping[str, object]) -> bool:
    info = event.get("Task Info", {})
    if isinstance(info, dict) and info.get("Failed") is True:
        return False
    reason = event.get("Task End Reason", "Success")
    if reason == "Success":
        return True
    return isinstance(reason, dict) and reason.get("Reason") == "Success"


def _task_duration(info: Mapping[str, object]) -> int:
    return max(0, _integer(info, "Finish Time") - _integer(info, "Launch Time"))


def _shuffle_read_bytes(metrics: Mapping[str, object]) -> int:
    shuffle = metrics.get("Shuffle Read Metrics", {})
    if not isinstance(shuffle, dict):
        return 0
    return max(
        0,
        _integer(shuffle, "Remote Bytes Read")
        + _integer(shuffle, "Local Bytes Read")
        + _integer(shuffle, "Remote Bytes Read To Disk"),
    )


def _integer(document: Mapping[str, object], key: str, default: int = 0) -> int:
    value = document.get(key, default) if isinstance(document, Mapping) else default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default