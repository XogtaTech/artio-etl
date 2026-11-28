"""ADR 0006 check: `when` guards, from the comparison up to a skipped run.

Three properties carry the feature and get the most attention here:

* **A guard resolves at the earliest point it can.** A parameter guard settles
  in the planner; a rowCount guard cannot, and must stay open until the
  executor has data.
* **Skipping propagates and stops there.** Anything reading a skipped dataframe
  is skipped; the run still succeeds.
* **Skipped work releases its inputs.** A branch that does not run must not pin
  cached frames for the rest of the run, which is the ADR 0003 interaction and
  the easiest thing to get quietly wrong.
"""

import json
from datetime import date
from pathlib import Path

import pytest

from etl_engine.errors import ErrorCode, SemanticValidationError
from etl_engine.guards import (
    GuardEvaluationError,
    coerce_operand,
    compare,
    evaluate,
)
from etl_engine.interpreter.execute import WriteResult, execute_plan
from etl_engine.interpreter.plan import build_plan
from etl_engine.interpreter.render import plan_document, render_plan_text
from etl_engine.models import GuardOperator, GuardSpec, parse_pipeline
from etl_engine.parameters import TypedValue, parse_parameters
from etl_engine.validation.schema import structural_errors
from etl_engine.validation.semantic import validate_semantics

# The curated tier (overlay + Spark catalog snapshot), pinned as a golden: the
# registry these tests were written against. The shipped registries are in
# schemas/ (see etl_engine/repository.py).
CURATED_REGISTRY = Path(__file__).resolve().parent / "golden/curated-registry.json"
REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
ARTIO_ROOT = Path(__file__).resolve().parents[3]
REGISTRY = json.loads((CURATED_REGISTRY).read_text())


# --- builders ---------------------------------------------------------------

def block(name, **extra):
    source = {
        "kind": "file", "connection": "c", "format": "parquet",
        "path": "{}/*.parquet".format(name),
    }
    return {"name": name, "source": source, **extra}


def join(name, left, right, **extra):
    return {"name": name, "left": left, "right": right, "type": "left", "using": ["k"], **extra}


def target(block_name, **extra):
    return {
        "block": block_name, "format": "iceberg", "catalog": "c",
        "table": "t_" + block_name, "load": {"mode": "append"}, **extra,
    }


def document(blocks, joins=(), targets=(), parameters=(), version="1.2"):
    pipeline = {"name": "p", "blocks": list(blocks), "targets": list(targets)}
    if joins:
        pipeline["joins"] = list(joins)
    if parameters:
        pipeline["parameters"] = list(parameters)
    return {"version": version, "pipeline": pipeline}


def when_parameter(name, operator, value):
    return {"kind": "parameter", "parameter": name, "operator": operator, "value": value}


def when_rows(dataframe, operator="greaterThan", value=0):
    return {"kind": "rowCount", "dataframe": dataframe, "operator": operator, "value": value}


def declare(name, type_name="string"):
    return {"name": name, "type": type_name}


def values(**supplied):
    """Parse supplied values the way a run does, so guards see real types."""
    declared = [declare(name, "string") for name in supplied]
    return parse_parameters(
        tuple(parse_pipeline(document([block("df_a")], parameters=declared)).parameters),
        supplied,
    )


def semantics(doc):
    return validate_semantics(parse_pipeline(doc), registry=REGISTRY)


def codes(report):
    return [error.code for error in report.errors]


# --- the comparison itself --------------------------------------------------

@pytest.mark.parametrize(
    "left,operator,right,expected",
    [
        ("full", GuardOperator.EQUALS, "full", True),
        ("full", GuardOperator.EQUALS, "delta", False),
        ("full", GuardOperator.NOT_EQUALS, "delta", True),
        ("eu", GuardOperator.IN, ("us", "eu"), True),
        ("apac", GuardOperator.IN, ("us", "eu"), False),
        ("apac", GuardOperator.NOT_IN, ("us", "eu"), True),
        (5, GuardOperator.GREATER_THAN, 0, True),
        (0, GuardOperator.GREATER_THAN, 0, False),
        (0, GuardOperator.GREATER_OR_EQUAL, 0, True),
        (1, GuardOperator.LESS_THAN, 2, True),
        (2, GuardOperator.LESS_OR_EQUAL, 2, True),
    ],
)
def test_each_operator_answers_as_written(left, operator, right, expected) -> None:
    assert compare(left, operator, right) is expected


def test_a_literal_is_parsed_as_the_declared_type_not_compared_as_text() -> None:
    # A `date` parameter holds a date; comparing it against the string it was
    # written as must succeed, or every date guard would be silently false.
    guard = GuardSpec.parse(when_parameter("as_of", "equals", "2026-07-31"))
    operand, message = coerce_operand(guard, "date", "as_of")

    assert message is None
    assert operand == date(2026, 7, 31)
    assert compare(date(2026, 7, 31), guard.operator, operand) is True


def test_a_number_written_as_text_still_compares_as_a_number() -> None:
    guard = GuardSpec.parse(when_parameter("batch", "greaterThan", "100"))
    operand, message = coerce_operand(guard, "bigint", "batch")

    assert message is None
    assert compare(101, guard.operator, operand) is True
    assert compare(99, guard.operator, operand) is False


def test_ordering_a_boolean_is_refused_rather_than_answered() -> None:
    guard = GuardSpec.parse(when_parameter("full", "greaterThan", True))
    _, message = coerce_operand(guard, "boolean", "full")

    assert message is not None and "ordering" in message


def test_a_literal_the_parameter_could_never_hold_is_refused() -> None:
    guard = GuardSpec.parse(when_parameter("batch", "equals", "not-a-number"))
    _, message = coerce_operand(guard, "bigint", "batch")

    assert message is not None


def test_an_unanswerable_guard_raises_rather_than_reading_as_false() -> None:
    # False skips a branch; unanswerable has to stop the run, or a broken guard
    # looks exactly like a branch that was not wanted.
    guard = GuardSpec.parse(when_rows("df_a"))
    with pytest.raises(GuardEvaluationError):
        evaluate(guard, {}, {}, row_count=None)

    missing = GuardSpec.parse(when_parameter("absent", "equals", "x"))
    with pytest.raises(GuardEvaluationError):
        evaluate(missing, {}, {})


# --- the contract -----------------------------------------------------------

def test_the_schema_accepts_a_guard_on_every_node_kind() -> None:
    doc = document(
        [block("df_a", when=when_parameter("mode", "equals", "full")), block("df_b")],
        [join("df_j", "df_a", "df_b", when=when_rows("df_b"))],
        [target("df_j", when=when_rows("df_j", "greaterThan", 0))],
        parameters=[declare("mode")],
    )

    assert structural_errors(doc) == []


def test_a_guard_survives_a_round_trip_through_the_model() -> None:
    doc = document(
        [block("df_a", when=when_parameter("mode", "in", ["full", "delta"]))],
        targets=[target("df_a", when=when_rows("df_a"))],
        parameters=[declare("mode")],
    )

    assert parse_pipeline(doc).to_dict() == doc


# --- semantic validation ----------------------------------------------------

def test_a_guard_on_an_undeclared_parameter_is_reported() -> None:
    doc = document(
        [block("df_a", when=when_parameter("nowhere", "equals", "x"))],
        targets=[target("df_a")],
    )

    assert ErrorCode.GUARD_PARAMETER_NOT_FOUND in codes(semantics(doc))


def test_a_guard_on_an_unknown_dataframe_is_reported() -> None:
    doc = document([block("df_a", when=when_rows("df_missing"))], targets=[target("df_a")])

    assert ErrorCode.GUARD_REFERENCE_NOT_FOUND in codes(semantics(doc))


def test_a_block_cannot_count_its_own_rows() -> None:
    doc = document([block("df_a", when=when_rows("df_a"))], targets=[target("df_a")])
    report = semantics(doc)

    assert ErrorCode.GUARD_SELF_REFERENCE in codes(report)
    # Reported as what it is, not as the dependency cycle it technically forms.
    assert ErrorCode.DEPENDENCY_CYCLE not in codes(report)


def test_a_target_may_count_the_dataframe_it_writes() -> None:
    # "Write only if there are rows" is the whole point of a target guard.
    doc = document([block("df_a")], targets=[target("df_a", when=when_rows("df_a"))])

    assert semantics(doc).ok


def test_a_comparison_the_declared_type_cannot_hold_is_reported() -> None:
    doc = document(
        [block("df_a", when=when_parameter("batch", "equals", "not-a-number"))],
        targets=[target("df_a")],
        parameters=[declare("batch", "bigint")],
    )
    report = semantics(doc)

    assert ErrorCode.GUARD_VALUE_TYPE_MISMATCH in codes(report)
    assert report.errors[0].path == "/pipeline/blocks/0/when"


def test_guards_can_close_a_dependency_cycle_and_it_is_detected() -> None:
    doc = document(
        [block("df_a", when=when_rows("df_j"))],
        [join("df_j", "df_a", "df_a")],
        [target("df_j")],
    )

    assert ErrorCode.DEPENDENCY_CYCLE in codes(semantics(doc))


# --- planning ---------------------------------------------------------------

def guarded_branch(**overrides):
    """A pipeline with one guarded block feeding a join and a target."""
    return document(
        [
            block("df_full", when=when_parameter("mode", "equals", "full")),
            block("df_delta"),
        ],
        [join("df_merged", "df_full", "df_delta")],
        [target("df_merged"), target("df_delta")],
        parameters=[declare("mode")],
        **overrides,
    )


def plan_with(doc, **supplied):
    pipeline = parse_pipeline(doc)
    parameters = parse_parameters(pipeline.parameters, supplied) if supplied else None
    return build_plan(pipeline, parameters)


def test_a_parameter_guard_is_settled_before_spark_starts() -> None:
    result = plan_with(guarded_branch(), mode="delta")

    assert result.node("df_full").skipped is True
    assert "parameter 'mode' equals" in result.node("df_full").skip_reason


def test_a_met_parameter_guard_leaves_the_node_running() -> None:
    result = plan_with(guarded_branch(), mode="full")

    assert result.node("df_full").skipped is False
    assert result.node("df_full").conditional is False


def test_skipping_reaches_everything_downstream() -> None:
    result = plan_with(guarded_branch(), mode="delta")

    assert result.node("df_merged").skipped is True
    assert result.node("df_merged").skip_reason == "input 'df_full' was skipped"
    # The target on the join goes with it; the independent one does not.
    assert [t.skipped for t in result.targets] == [True, False]


def test_a_plan_without_values_leaves_a_parameter_guard_open() -> None:
    result = plan_with(guarded_branch())

    assert result.node("df_full").skipped is False
    assert result.node("df_full").conditional is True


def test_a_row_count_guard_is_never_settled_by_the_planner() -> None:
    doc = document(
        [block("df_a"), block("df_b", when=when_rows("df_a"))],
        targets=[target("df_b")],
    )

    assert plan_with(doc).node("df_b").conditional is True


def test_a_counted_dataframe_is_ordered_first_and_counted_as_a_consumer() -> None:
    doc = document(
        [block("df_b", when=when_rows("df_a")), block("df_a")],
        targets=[target("df_b")],
    )
    result = plan_with(doc)

    assert result.order.index("df_a") < result.order.index("df_b")
    assert result.node("df_a").dependencies == ()
    assert result.node("df_b").dependencies == ("df_a",)
    assert result.node("df_a").consumer_count == 1


def test_a_target_that_counts_its_own_input_consumes_it_twice() -> None:
    # The count and the write are two separate consumptions, and the ledger has
    # to be told about both or the frame is released a write too early.
    doc = document([block("df_a")], targets=[target("df_a", when=when_rows("df_a"))])
    result = plan_with(doc)

    assert result.node("df_a").consumer_count == 2
    assert result.node("df_a").cache is True


def test_a_skipped_consumer_does_not_keep_its_input_cached() -> None:
    # df_shared feeds two targets; guarding one off leaves a single consumer,
    # and a single consumer is not worth caching.
    doc = document(
        [block("df_shared")],
        targets=[
            target("df_shared"),
            dict(target("df_shared"), table="t_second",
                 when=when_parameter("mode", "equals", "full")),
        ],
        parameters=[declare("mode")],
    )

    both = plan_with(doc, mode="full")
    assert both.node("df_shared").consumer_count == 2
    assert both.node("df_shared").cache is True

    one = plan_with(doc, mode="delta")
    assert one.node("df_shared").consumer_count == 1
    assert one.node("df_shared").cache is False


def test_a_skipped_node_is_never_cached_however_many_consumers_it_had() -> None:
    doc = document(
        [block("df_a", cache=True, when=when_parameter("mode", "equals", "full"))],
        targets=[target("df_a")],
        parameters=[declare("mode")],
    )

    assert plan_with(doc, mode="delta").node("df_a").cache is False


def test_a_guard_naming_an_unknown_dataframe_still_fails_in_the_planner() -> None:
    # Semantic validation catches this first; the planner is the backstop for
    # callers that skip it, and must not raise KeyError.
    doc = document([block("df_a", when=when_rows("df_missing"))], targets=[target("df_a")])

    with pytest.raises(SemanticValidationError) as failure:
        plan_with(doc)
    assert failure.value.errors[0].code == ErrorCode.GUARD_REFERENCE_NOT_FOUND


# --- plan output ------------------------------------------------------------

def test_an_unguarded_plan_renders_exactly_as_it_did_before_guards_existed() -> None:
    doc = document([block("df_a")], targets=[target("df_a")], version="1.0")
    rendered = plan_document(plan_with(doc), "1.0")

    assert "guard" not in rendered["nodes"][0]
    assert "skipped" not in rendered["nodes"][0]
    assert "skipped" not in rendered["targets"][0]


def test_the_plan_says_what_was_skipped_and_why() -> None:
    rendered = plan_document(plan_with(guarded_branch(), mode="delta"), "1.2")
    skipped = {node["name"]: node for node in rendered["nodes"] if node.get("skipped")}

    assert set(skipped) == {"df_full", "df_merged"}
    assert skipped["df_full"]["guard"] == 'parameter \'mode\' equals "full"'
    assert skipped["df_merged"]["skipReason"] == "input 'df_full' was skipped"


def test_the_text_plan_marks_open_decisions_apart_from_settled_ones() -> None:
    text = render_plan_text(plan_with(guarded_branch()), "1.2")
    assert "[conditional: parameter 'mode' equals" in text

    text = render_plan_text(plan_with(guarded_branch(), mode="delta"), "1.2")
    assert "[SKIPPED: guard not met" in text


def test_a_plan_never_prints_a_supplied_parameter_value() -> None:
    # Plans go into CI logs. The literal from the document is contract data and
    # may appear; the value the run was given may not.
    doc = document(
        [block("df_a", when=when_parameter("mode", "equals", "full"))],
        targets=[target("df_a")],
        parameters=[declare("mode")],
    )
    rendered = json.dumps(plan_document(plan_with(doc, mode="a-secret-looking-value"), "1.2"))

    assert "a-secret-looking-value" not in rendered


# --- execution --------------------------------------------------------------

class Frame:
    """A dataframe stand-in that can be counted, cached and released."""

    def __init__(self, name, rows=1) -> None:
        self.name = name
        self.rows = rows
        # No projection is declared in these pipelines, so the column list only
        # has to satisfy the discovered-schema check.
        self.columns = ["k"]
        self.cached = False
        self.unpersisted = 0
        self.counts = 0

    def cache(self):
        self.cached = True
        return self

    def unpersist(self):
        self.unpersisted += 1
        return self

    def count(self):
        self.counts += 1
        return self.rows

    def join(self, other, on, how):
        return Frame("{}+{}".format(self.name, other.name), self.rows)


class Reader:
    def __init__(self, rows=None) -> None:
        self.rows = rows or {}
        self.read_order = []

    def read(self, block, artifacts):
        self.read_order.append(block.name)
        return Frame(block.name, self.rows.get(block.name, 1))


class Writer:
    def __init__(self) -> None:
        self.writes = []

    def write(self, dataframe, target):
        self.writes.append(target.table)
        return WriteResult(rows_written=1)


def execute(doc, rows=None, supplied=None, **kwargs):
    pipeline = parse_pipeline(doc)
    parameters = parse_parameters(pipeline.parameters, supplied) if supplied else None
    plan = build_plan(pipeline, parameters)
    reader, writer = Reader(rows), Writer()
    result = execute_plan(
        plan, pipeline, reader, writer, REGISTRY, parameters=parameters, **kwargs
    )
    return result, reader, writer


def test_an_empty_batch_is_not_written_and_the_run_still_succeeds() -> None:
    doc = document([block("df_a")], targets=[target("df_a", when=when_rows("df_a"))])
    result, _, writer = execute(doc, rows={"df_a": 0})

    assert writer.writes == []
    assert result.status == "succeeded"
    assert result.stage("df_a -> t_df_a").status == "skipped"
    assert "row count of 'df_a'" in result.stage("df_a -> t_df_a").skip_reason


def test_a_batch_with_rows_is_written() -> None:
    doc = document([block("df_a")], targets=[target("df_a", when=when_rows("df_a"))])
    _, _, writer = execute(doc, rows={"df_a": 7})

    assert writer.writes == ["t_df_a"]


def test_a_skipped_source_is_never_read() -> None:
    result, reader, writer = execute(guarded_branch(), supplied={"mode": "delta"})

    assert reader.read_order == ["df_delta"]
    assert writer.writes == ["t_df_delta"]
    assert result.skipped() == ("df_full", "df_merged", "df_merged -> t_df_merged")
    assert result.status == "succeeded"


def test_a_run_time_skip_propagates_to_everything_downstream() -> None:
    doc = document(
        [block("df_a"), block("df_b", when=when_rows("df_a"))],
        [join("df_j", "df_b", "df_a")],
        [target("df_j"), target("df_a")],
    )
    result, _, writer = execute(doc, rows={"df_a": 0})

    assert result.skipped() == ("df_b", "df_j", "df_j -> t_df_j")
    assert writer.writes == ["t_df_a"]
    assert result.status == "succeeded"


def test_a_skipped_branch_releases_the_input_it_would_have_read() -> None:
    """The ADR 0003 interaction: a branch that does not run must not pin cache.

    df_shared feeds two consumers, so it is cached. One consumer is guarded off
    at run time; the frame must be released as soon as the last live consumer
    finishes, not held to the end of the run.
    """
    doc = document(
        [
            block("df_shared"),
            block("df_guarded", when=when_rows("df_shared", "greaterThan", 100)),
        ],
        [join("df_j", "df_guarded", "df_shared")],
        [target("df_j"), target("df_shared")],
    )
    frames = {}

    class RecordingReader(Reader):
        def read(self, block, artifacts):
            self.read_order.append(block.name)
            frames[block.name] = Frame(block.name, self.rows.get(block.name, 1))
            return frames[block.name]

    pipeline = parse_pipeline(doc)
    plan = build_plan(pipeline)
    reader = RecordingReader({"df_shared": 5})
    execute_plan(plan, pipeline, reader, Writer(), REGISTRY)

    assert frames["df_shared"].cached is True
    assert frames["df_shared"].unpersisted == 1


def test_the_ledger_is_not_double_decremented_by_a_plan_time_skip() -> None:
    # A node the planner ruled out contributed no edges to the consumer counts,
    # so telling the ledger about it would release a live frame early.
    doc = document(
        [
            block("df_shared"),
            block("df_off", when=when_parameter("mode", "equals", "full")),
        ],
        [join("df_j", "df_off", "df_shared")],
        [target("df_j"), target("df_shared"), dict(target("df_shared"), table="t_again")],
        parameters=[declare("mode")],
    )
    result, _, writer = execute(doc, supplied={"mode": "delta"})

    assert writer.writes == ["t_df_shared", "t_again"]
    assert result.status == "succeeded"


def test_a_dry_run_leaves_a_data_guard_open_instead_of_answering_it() -> None:
    # Fixtures are not production. Answering here would report a fact about the
    # fixture bundle as a fact about the warehouse.
    doc = document([block("df_a")], targets=[target("df_a", when=when_rows("df_a"))])
    _, _, writer = execute(doc, rows={"df_a": 0}, resolve_data_guards=False)

    assert writer.writes == ["t_df_a"]


def test_a_counted_dataframe_is_counted_once() -> None:
    doc = document([block("df_a")], targets=[target("df_a", when=when_rows("df_a"))])
    frames = {}

    class RecordingReader(Reader):
        def read(self, block, artifacts):
            self.read_order.append(block.name)
            frames[block.name] = Frame(block.name, 5)
            return frames[block.name]

    pipeline = parse_pipeline(doc)
    execute_plan(build_plan(pipeline), pipeline, RecordingReader(), Writer(), REGISTRY)

    assert frames["df_a"].counts == 1
    assert frames["df_a"].cached is True


def test_every_target_skipped_is_a_success_not_a_failure() -> None:
    doc = document(
        [block("df_a")],
        targets=[target("df_a", when=when_rows("df_a"))],
    )
    result, _, writer = execute(doc, rows={"df_a": 0})

    assert result.status == "succeeded"
    assert writer.writes == []


# --- lineage ----------------------------------------------------------------

def test_a_skipped_target_is_not_claimed_as_an_edge_that_ran() -> None:
    """A lineage edge into a table nothing was written to is worse than none.

    Nobody goes looking for an entry that is already in the catalog, so a false
    edge is believed indefinitely (ADR 0006).
    """
    from etl_engine.lineage import events_for_manifest

    doc = document(
        [block("df_a")],
        targets=[target("df_a"), dict(target("df_a"), table="t_maybe")],
    )
    pipeline = parse_pipeline(doc)
    manifest = {
        "runId": "01J0",
        "status": "succeeded",
        "startedAt": "2026-07-31T00:00:00Z",
        "finishedAt": "2026-07-31T00:01:00Z",
        "pipeline": {"path": "p.pipeline.json", "commitSha": "abc"},
        "targets": [
            {"table": "t_df_a", "status": "succeeded"},
            {"table": "t_maybe", "status": "skipped"},
        ],
    }

    start, complete = events_for_manifest(pipeline, manifest)

    written = [output["name"] for output in complete["outputs"]]
    assert any("t_df_a" in name for name in written)
    assert not any("t_maybe" in name for name in written)
    # START claims the whole graph: at that point nothing has been ruled out.
    assert len(start["outputs"]) == 2


def test_a_run_that_wrote_everything_still_reports_every_edge() -> None:
    from etl_engine.lineage import events_for_manifest

    doc = document([block("df_a")], targets=[target("df_a")])
    manifest = {
        "runId": "01J0",
        "status": "succeeded",
        "pipeline": {},
        "targets": [{"table": "t_df_a", "status": "succeeded"}],
    }

    _, complete = events_for_manifest(parse_pipeline(doc), manifest)
    assert len(complete["outputs"]) == 1
