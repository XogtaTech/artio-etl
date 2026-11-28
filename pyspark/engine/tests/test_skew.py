import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from etl_engine.skew import SkewReportError, analyze_event_log

MIB = 1024 * 1024
REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ARTIO_ROOT = Path(__file__).resolve().parents[3]
REPORT_SCHEMA = json.loads(
    (ARTIO_ROOT / "schemas/skew-report.schema.json").read_text(encoding="utf-8")
)


def write_log(path: Path, events) -> Path:
    path.write_text("".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")
    return path


def stage(stage_id=7, name="sort-merge join"):
    return {
        "Event": "SparkListenerStageSubmitted",
        "Stage Info": {
            "Stage ID": stage_id,
            "Stage Attempt ID": 0,
            "Stage Name": name,
        },
    }


def task(index, duration_ms, shuffle_mib=10, *, failed=False):
    return {
        "Event": "SparkListenerTaskEnd",
        "Stage ID": 7,
        "Stage Attempt ID": 0,
        "Task End Reason": "ExceptionFailure" if failed else "Success",
        "Task Info": {"Task ID": index + 100, "Index": index, "Failed": failed},
        "Task Metrics": {
            "Executor Run Time": duration_ms,
            "Shuffle Read Metrics": {
                "Remote Bytes Read": shuffle_mib * MIB,
                "Local Bytes Read": 0,
            },
        },
    }


def test_reports_duration_and_shuffle_skew_with_targeted_hints(tmp_path: Path) -> None:
    path = write_log(
        tmp_path / "events.json",
        [stage(), task(0, 1_000), task(1, 1_100), task(2, 900), task(3, 8_000, 180)],
    )

    report = analyze_event_log(path)

    assert report["stagesAnalyzed"] == 1
    finding = report["skewedStages"][0]
    assert finding["name"] == "sort-merge join"
    assert finding["signals"] == ["shuffle-read-skew", "task-duration-skew"]
    assert finding["durationMs"]["maxToMedianRatio"] == 7.619
    assert finding["shuffleReadBytes"]["max"] == 180 * MIB
    assert any("Repartition" in hint for hint in finding["hints"])
    assert any("slow partition" in hint for hint in finding["hints"])
    assert not list(Draft202012Validator(REPORT_SCHEMA).iter_errors(report))


def test_balanced_stage_is_analyzed_without_a_finding(tmp_path: Path) -> None:
    path = write_log(
        tmp_path / "events.json",
        [stage(), task(0, 900), task(1, 1_000), task(2, 1_100), task(3, 1_200)],
    )

    report = analyze_event_log(path)

    assert report == {"reportVersion": "1.0", "stagesAnalyzed": 1, "skewedStages": []}


def test_failed_task_attempt_does_not_create_a_false_finding(tmp_path: Path) -> None:
    path = write_log(
        tmp_path / "events.json",
        [
            stage(),
            task(0, 60_000, 500, failed=True),
            task(0, 900),
            task(1, 1_000),
            task(2, 1_100),
            task(3, 1_200),
        ],
    )

    assert analyze_event_log(path)["skewedStages"] == []


def test_spark_v2_event_log_directory_discovers_only_event_segments(tmp_path: Path) -> None:
    application = tmp_path / "eventlog_v2_local-123"
    application.mkdir()
    write_log(
        application / "events_1_local-123",
        [stage(), task(0, 900), task(1, 1_000), task(2, 1_100), task(3, 1_200)],
    )
    (application / "appstatus_local-123").write_text("", encoding="utf-8")
    (application / ".appstatus_local-123.crc").write_bytes(b"not-json")

    report = analyze_event_log(tmp_path)

    assert report["stagesAnalyzed"] == 1
    assert report["skewedStages"] == []


def test_invalid_event_log_fails_with_its_line_number(tmp_path: Path) -> None:
    path = tmp_path / "events.json"
    path.write_text('{}\n{"Event":\n', encoding="utf-8")

    with pytest.raises(SkewReportError, match=r"events\.json:2"):
        analyze_event_log(path)