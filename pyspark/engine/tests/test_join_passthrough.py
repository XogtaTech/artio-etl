"""ADR 0007 check: `type: "passthrough"` — a derived dataframe from one input.

The feature exists because the workaround it replaces silently loses rows, so
the test that matters most is the comparison: the same routing expressed as a
self semi-join and as a passthrough, over data with a null key. One drops a row and
reports success. That contrast is the justification, so it is asserted rather
than described.
"""

import json
from pathlib import Path

import pytest

from etl_engine.errors import ErrorCode
from etl_engine.interpreter.execute import WriteResult, execute_plan
from etl_engine.interpreter.plan import build_plan
from etl_engine.lineage import LineageContext, column_origins, job_event
from etl_engine.models import JoinSpec, JoinType, parse_pipeline
from etl_engine.sources.connections import Connection, MappingConnectionResolver
from etl_engine.sources.files import FileSourceReader
from etl_engine.validation.schema import structural_errors
from etl_engine.validation.semantic import validate_semantics

# The curated tier (overlay + Spark catalog snapshot), pinned as a golden: the
# registry these tests were written against. The shipped registries are in
# schemas/ (see etl_engine/repository.py).
CURATED_REGISTRY = Path(__file__).resolve().parent / "golden/curated-registry.json"
REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SNOOK_ROOT = Path(__file__).resolve().parents[3]
REGISTRY = json.loads((CURATED_REGISTRY).read_text())


# --- builders ---------------------------------------------------------------

def block(name="df_src", columns=None):
    return {
        "name": name,
        "source": {
            "kind": "file", "connection": "lake", "format": "parquet", "path": name,
        },
        **({"columns": columns} if columns else {}),
    }


def passthrough(name, left="df_src", predicates=("region = 'US'",)):
    return {"name": name, "left": left, "type": "passthrough", "filters": list(predicates)}


def target(block_name, table):
    return {
        "block": block_name, "format": "iceberg", "catalog": "lake",
        "table": table, "load": {"mode": "append"},
    }


def document(blocks, joins, targets, version="1.3"):
    return {"version": version, "pipeline": {
        "name": "p", "blocks": list(blocks), "joins": list(joins), "targets": list(targets),
    }}


def routing(columns=None):
    """One source split two ways — the case the type was added for."""
    return document(
        [block(columns=columns)],
        [passthrough("df_us"), passthrough("df_rest", predicates=("region <> 'US'",))],
        [target("df_us", "gold.us"), target("df_rest", "gold.rest")],
    )


def codes(report):
    return [error.code for error in report.errors]


# --- the contract -----------------------------------------------------------

def test_a_passthrough_needs_no_right_hand_side() -> None:
    assert structural_errors(routing()) == []


@pytest.mark.parametrize(
    "malformed",
    [
        pytest.param({"right": "df_src"}, id="a right-hand side"),
        pytest.param({"using": ["id"]}, id="join keys"),
    ],
)
def test_a_passthrough_may_not_carry_join_fields(malformed) -> None:
    # Forbidden rather than ignored: a document must not carry a field that
    # does nothing, because the next reader will assume it does something.
    node = {**passthrough("df_us"), **malformed}
    assert structural_errors(document([block()], [node], [target("df_us", "g.t")])) != []


@pytest.mark.parametrize(
    "predicates", [pytest.param(None, id="omitted"), pytest.param([], id="empty")]
)
def test_a_passthrough_without_a_predicate_is_refused(predicates) -> None:
    # A passthrough with no predicate is an alias with a misleading name.
    node = {"name": "df_us", "left": "df_src", "type": "passthrough"}
    if predicates is not None:
        node["filters"] = predicates
    assert structural_errors(document([block()], [node], [target("df_us", "g.t")])) != []


def test_every_other_join_type_still_requires_two_inputs() -> None:
    node = {"name": "df_j", "left": "df_src", "type": "inner", "using": ["id"]}
    assert structural_errors(document([block()], [node], [target("df_j", "g.t")])) != []


def test_a_passthrough_survives_a_round_trip_through_the_model() -> None:
    assert parse_pipeline(routing()).to_dict() == routing()


def test_a_node_reports_its_own_arity() -> None:
    # Six call sites used to reach for `right`; they now ask here instead.
    filtered = JoinSpec.parse(passthrough("df_us"))
    joined = JoinSpec.parse({"name": "df_j", "left": "a", "right": "b", "type": "inner"})

    assert filtered.inputs == ("df_src",) and filtered.is_passthrough
    assert joined.inputs == ("a", "b") and not joined.is_passthrough


# --- planning and validation ------------------------------------------------

def test_a_passthrough_reads_one_dataframe() -> None:
    plan = build_plan(parse_pipeline(routing()))

    assert plan.node("df_us").dependencies == ("df_src",)
    # Two passthroughs, one read each — two self-joins would have counted four.
    assert plan.node("df_src").consumer_count == 2
    assert plan.node("df_src").cache is True


def test_a_passthrough_is_ordered_after_the_dataframe_it_reads() -> None:
    doc = document(
        [block()],
        [passthrough("df_second", left="df_first"), passthrough("df_first")],
        [target("df_second", "g.t")],
    )
    order = build_plan(parse_pipeline(doc)).order

    assert order.index("df_first") < order.index("df_second")


def test_a_passthrough_on_an_unknown_dataframe_is_reported() -> None:
    doc = document([block()], [passthrough("df_us", left="df_missing")],
                   [target("df_us", "g.t")])

    assert ErrorCode.JOIN_REFERENCE_NOT_FOUND in codes(validate_semantics(parse_pipeline(doc)))


def test_passthroughs_can_close_a_cycle_and_it_is_detected() -> None:
    doc = document(
        [block()],
        [passthrough("df_a", left="df_b"), passthrough("df_b", left="df_a")],
        [target("df_a", "g.t")],
    )

    assert ErrorCode.DEPENDENCY_CYCLE in codes(validate_semantics(parse_pipeline(doc)))


def test_a_passthrough_produces_exactly_its_input_columns() -> None:
    columns = [
        {"name": "id", "type": "bigint", "keep": True},
        {"name": "region", "type": "string", "keep": True},
    ]
    report = validate_semantics(parse_pipeline(routing(columns=columns)), registry=REGISTRY)

    assert report.ok
    assert report.columns["df_us"] == ("id", "region")
    assert report.columns["df_rest"] == ("id", "region")


def test_a_passthrough_can_never_produce_an_ambiguous_column() -> None:
    # It contributes no second input, so the check that catches a name arriving
    # from both sides does not apply — chaining passthroughs must stay legal.
    columns = [{"name": "id", "type": "bigint", "keep": True}]
    doc = document(
        [block(columns=columns)],
        [passthrough("df_a"), passthrough("df_b", left="df_a", predicates=("id > 1",))],
        [target("df_b", "g.t")],
    )
    report = validate_semantics(parse_pipeline(doc), registry=REGISTRY)

    assert report.ok, codes(report)
    assert ErrorCode.AMBIGUOUS_JOIN_OUTPUT not in codes(report)


def test_a_passthrough_target_can_carry_quality_rules_like_any_dataframe() -> None:
    # The point of deriving a *named* dataframe rather than filtering at the
    # write: everything downstream treats it as an ordinary input.
    columns = [{"name": "id", "type": "bigint", "keep": True}]
    doc = routing(columns=columns)
    doc["pipeline"]["targets"][0]["quality"] = {
        "deadLetter": {"format": "iceberg", "catalog": "lake", "table": "q.rejects"},
        "columns": [{"column": "id", "kind": "notNull"}],
    }
    report = validate_semantics(parse_pipeline(doc), registry=REGISTRY)

    assert report.ok, codes(report)


# --- lineage ----------------------------------------------------------------

def test_a_passthrough_predicate_is_recorded_as_an_indirect_influence() -> None:
    """Predicates decide which rows survive without contributing a value.

    That is exactly OpenLineage's INDIRECT, and it is what an impact analysis
    asks for when it wants to know why rows went missing.
    """
    columns = [
        {"name": "id", "type": "bigint", "keep": True},
        {"name": "region", "type": "string", "keep": True},
    ]
    _, influences = column_origins(parse_pipeline(routing(columns=columns)), {})

    fields = {origin.field for origin in influences.get("df_us", ())}
    assert "region" in fields
    # `id` is not named by the predicate, so it did not shape the row set.
    assert "id" not in fields
    assert all(origin.kind == "INDIRECT" for origin in influences.get("df_us", ()))


def test_a_filtered_dataframe_still_reports_its_columns_downstream() -> None:
    columns = [{"name": "id", "type": "bigint", "keep": True},
               {"name": "region", "type": "string", "keep": True}]
    event = job_event(parse_pipeline(routing(columns=columns)), LineageContext())

    assert len(event["outputs"]) == 2
    fields = event["outputs"][0]["facets"]["columnLineage"]["fields"]
    assert set(fields) == {"id", "region"}


# --- against Spark ----------------------------------------------------------

class CollectingWriter:
    def __init__(self) -> None:
        self.routed = {}

    def write(self, dataframe, target_spec):
        self.routed[target_spec.table] = sorted(row["name"] for row in dataframe.collect())
        return WriteResult(rows_written=len(self.routed[target_spec.table]))


@pytest.fixture
def routed(spark, tmp_path):
    """Five rows through both routings; one row has a null key."""
    rows = [
        (1, "US", "alice"), (2, "EU", "bruno"), (3, "US", "carla"),
        (4, "EU", "dieter"), (None, "US", "no-key"),
    ]
    spark.createDataFrame(rows, "id bigint, region string, name string").write.parquet(
        str(tmp_path / "df_src")
    )

    def run(doc):
        pipeline = parse_pipeline(doc)
        reader = FileSourceReader(
            spark, MappingConnectionResolver({"lake": Connection(name="lake", url=str(tmp_path))})
        )
        writer = CollectingWriter()
        execute_plan(build_plan(pipeline), pipeline, reader, writer, REGISTRY)
        return writer.routed

    return run


def test_routing_with_a_passthrough_keeps_every_row(routed) -> None:
    result = routed(routing())

    assert result["gold.us"] == ["alice", "carla", "no-key"]
    assert result["gold.rest"] == ["bruno", "dieter"]
    assert sum(len(names) for names in result.values()) == 5


def test_the_self_join_it_replaces_drops_the_null_key_row(routed) -> None:
    """Why the type exists, stated as a test.

    A `semi` join keeps left rows that find a match, and a match is a join on a
    key — so a null key matches nothing and the row disappears, with the run
    reporting success. Anyone tempted to revert to this pattern sees the cost.
    """
    self_join = {
        "name": "df_us", "left": "df_src", "right": "df_src", "type": "semi",
        "using": ["id"], "filters": ["region = 'US'"],
    }
    result = routed(document([block()], [self_join], [target("df_us", "gold.us")], version="1.0"))

    assert result["gold.us"] == ["alice", "carla"]
    assert "no-key" not in result["gold.us"]


def test_several_predicates_all_apply(routed) -> None:
    doc = document(
        [block()],
        [passthrough("df_us", predicates=("region = 'US'", "name <> 'no-key'"))],
        [target("df_us", "gold.us")],
    )

    assert routed(doc)["gold.us"] == ["alice", "carla"]


def test_a_passthrough_reads_its_input_once_however_many_share_the_source(routed, spark) -> None:
    # Three filters over one source: the planner caches it and the reader is
    # asked for it once, which is the cost argument for this type.
    doc = document(
        [block()],
        [
            passthrough("df_a", predicates=("region = 'US'",)),
            passthrough("df_b", predicates=("region = 'EU'",)),
            passthrough("df_c", predicates=("id > 2",)),
        ],
        [target("df_a", "g.a"), target("df_b", "g.b"), target("df_c", "g.c")],
    )
    plan = build_plan(parse_pipeline(doc))

    assert plan.node("df_src").consumer_count == 3
    assert plan.node("df_src").cache is True
    assert set(routed(doc)) == {"g.a", "g.b", "g.c"}


# --- ingestion --------------------------------------------------------------

def ingestion(predicates=("region = 'US'",), transform=None):
    """One source, one passthrough, one target — and no join anywhere.

    Worth its own case: before this type existed a single-source pipeline had
    no way to filter rows at all, because blocks carry no predicates and the
    self-join workaround needed a key to match on.
    """
    columns = [
        {"name": "id", "type": "bigint", "keep": True},
        {"name": "region", "type": "string", "keep": True},
        {"name": "name", "type": "string", "keep": True,
         **({"transform": transform} if transform else {})},
    ]
    return document(
        [block(columns=columns)],
        [passthrough("df_clean", predicates=predicates)],
        [target("df_clean", "bronze.records")],
    )


def test_a_pipeline_whose_only_derived_node_takes_one_input_is_valid() -> None:
    doc = ingestion()

    assert structural_errors(doc) == []
    assert validate_semantics(parse_pipeline(doc), registry=REGISTRY).ok


def test_ingestion_does_not_cache_a_source_with_one_consumer() -> None:
    # Routing caches because two passthroughs read the source; ingestion has
    # one, and caching a frame read once buys nothing but memory.
    plan = build_plan(parse_pipeline(ingestion()))

    assert plan.node("df_src").consumer_count == 1
    assert plan.node("df_src").cache is False


def test_predicates_run_after_projection_so_they_name_output_columns(routed) -> None:
    """A predicate sees the projected dataframe, not the raw source.

    That is the difference between `name = 'alice'` matching and not matching
    once an author adds `upper` to the column, so it is asserted rather than
    left for someone to discover mid-ingestion.
    """
    doc = ingestion(predicates=("name = 'ALICE'",), transform={"fn": "upper"})
    doc["pipeline"]["targets"][0]["table"] = "gold.us"

    assert routed(doc)["gold.us"] == ["ALICE"]


def test_ingestion_keeps_rows_with_no_key(routed) -> None:
    # The whole point, restated for the single-source case: no key, no match
    # semantics, nothing to lose a null-keyed row to.
    doc = ingestion()
    doc["pipeline"]["targets"][0]["table"] = "gold.us"

    assert "no-key" in routed(doc)["gold.us"]
