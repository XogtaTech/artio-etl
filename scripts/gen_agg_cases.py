#!/usr/bin/env python3
"""Generate the aggregate conformance cases: small deterministic datasets,
one per shape the aggregate family needs — numeric spread for the variance
and moment family, integers for bitwise, booleans for every/any, duplicates
for mode and approx_count_distinct."""
import json


def spread(n):
    """A deterministic spread sample. An LCG rather than random: the rows are
    embedded in the cases file and both engines must read the identical stream,
    and the order matters — the sketch's retained set depends on the order
    values arrive in, not only on the multiset."""
    out, x = [], 12345
    for _ in range(n):
        x = (1103515245 * x + 12345) % (2 ** 31)
        out.append(round((x / 2 ** 31) * 200 - 100, 6))
    return out


CASES = [
    {
        # percentile_approx's sketch only loses anything once the retained set
        # is compressed, so the default accuracy answers exactly at this size
        # and proves nothing. The low accuracies are the real test: they force
        # compression, and a port that merges differently from Spark answers a
        # visibly different value rather than a slightly different one.
        "name": "percentile_approx_sketch",
        "columns": [{"name": "g", "type": "string"},
                    {"name": "v", "type": "double"}],
        "rows": [["k", v] for v in spread(600)] + [["k", None]],
        "groupBy": ["g"],
        "aggs": [
            {"column": "v", "fn": "percentile_approx", "args": [0.5],
             "alias": "p50_default"},
            {"column": "v", "fn": "percentile_approx", "args": [0.5, 100],
             "alias": "p50_acc100"},
            {"column": "v", "fn": "percentile_approx", "args": [0.5, 10],
             "alias": "p50_acc10"},
            {"column": "v", "fn": "percentile_approx", "args": [0.25, 10],
             "alias": "p25_acc10"},
            {"column": "v", "fn": "percentile_approx", "args": [0.9, 5],
             "alias": "p90_acc5"},
            {"column": "v", "fn": "percentile_approx", "args": [0.0],
             "alias": "p0"},
            {"column": "v", "fn": "percentile_approx", "args": [1.0],
             "alias": "p100"},
        ],
    },
    {
        # Duplicates, a null, and a group whose every value is null: the three
        # things the collectors have to agree with Spark about.
        "name": "collectors_by_group",
        "columns": [{"name": "g", "type": "string"},
                    {"name": "v", "type": "bigint"}],
        "rows": [["k", 2], ["k", 1], ["k", None], ["k", 2], ["k", 1],
                 ["z", None]],
        "groupBy": ["g"],
        "aggs": [
            {"column": "v", "fn": "collect_list"},
            {"column": "v", "fn": "collect_set"},
        ],
    },
    {
        "name": "moments_by_region",
        "columns": [{"name": "region", "type": "string"},
                    {"name": "balance", "type": "double"}],
        "rows": [["US", 1250], ["US", 99], ["US", 0],
                 ["EU", 42000.5], ["EU", -17.25],
                 ["APAC", 550], ["APAC", 550]],
        "groupBy": ["region"],
        "aggs": [
            {"column": "balance", "fn": "sum"},
            {"column": "balance", "fn": "avg"},
            {"column": "balance", "fn": "min"},
            {"column": "balance", "fn": "max"},
            {"column": "balance", "fn": "count"},
            {"column": "balance", "fn": "var_samp"},
            {"column": "balance", "fn": "var_pop"},
            {"column": "balance", "fn": "stddev_samp"},
            {"column": "balance", "fn": "stddev_pop"},
        ],
    },
    {
        "name": "skew_kurtosis",
        "columns": [{"name": "g", "type": "string"},
                    {"name": "v", "type": "double"}],
        "rows": [["g", 2], ["g", 4], ["g", 4], ["g", 4],
                 ["g", 5], ["g", 5], ["g", 7], ["g", 9]],
        "groupBy": ["g"],
        "aggs": [
            {"column": "v", "fn": "skewness"},
            {"column": "v", "fn": "kurtosis"},
            {"column": "v", "fn": "median"},
            {"column": "v", "fn": "variance"},
            {"column": "v", "fn": "stddev"},
        ],
    },
    {
        "name": "bitwise_and_boolean",
        "columns": [{"name": "k", "type": "string"},
                    {"name": "n", "type": "bigint"},
                    {"name": "ok", "type": "boolean"}],
        "rows": [["bits1", 6, True],
                 ["bits1", 3, True],
                 ["bits2", 15, False],
                 ["bits2", 9, False],
                 ["nulls_only", 1, None]],
        "groupBy": ["k"],
        "aggs": [
            {"column": "n", "fn": "bit_and"},
            {"column": "n", "fn": "bit_or"},
            {"column": "n", "fn": "bit_xor"},
            {"column": "ok", "fn": "every"},
            {"column": "ok", "fn": "any"},
            {"column": "ok", "fn": "bool_and"},
            {"column": "ok", "fn": "bool_or"},
        ],
    },
    {
        "name": "mode_distinct_first_last",
        "columns": [{"name": "k", "type": "string"},
                    {"name": "email", "type": "string"}],
        "rows": [["g", "a@x.com"], ["g", "a@x.com"], ["g", "b@x.com"],
                 ["h", "c@x.com"], ["h", "c@x.com"], ["h", "c@x.com"]],
        "groupBy": ["k"],
        "aggs": [
            {"column": "email", "fn": "mode"},
            {"column": "email", "fn": "approx_count_distinct"},
            {"column": "email", "fn": "first"},
            {"column": "email", "fn": "last"},
            {"column": "email", "fn": "count"},
        ],
    },
]


# ---------------------------------------------------------------------------
# DISTINCT, the second-wave aggregates, and the refusals. Edge-first: groups
# whose every input is null, duplicates, ties, int64 overflow, delimiter edges.
# ---------------------------------------------------------------------------

BIG = 9223372036854775807
COLS = [{"name": "g", "type": "string"}, {"name": "x", "type": "bigint"},
        {"name": "y", "type": "bigint"}, {"name": "d", "type": "double"},
        {"name": "s", "type": "string"}, {"name": "b", "type": "boolean"}]
# g, x, y, d, s, b. Group a has duplicates in every column, a null-bearing
# pair, and a null among otherwise equal values; b is entirely null; c is a
# single row; e carries NaN twice, which Spark treats as one distinct value.
ROWS = [
    ["a", 1, 10, 1.5, "p", True], ["a", 1, 10, 1.5, "p", True],
    ["a", 2, 20, 2.5, "q", False], ["a", 2, None, 2.5, "q", None],
    ["a", None, 30, None, None, True], ["a", 3, 10, 0.5, "p", False],
    ["b", None, None, None, None, None], ["b", None, None, None, None, None],
    ["c", 7, 7, 7.0, "r", True],
    ["e", 4, 4, "NaN", "u", False], ["e", 4, 4, "NaN", "u", False],
    ["e", 5, 5, 1.0, "v", True],
]


def case(name, aggs, cols=COLS, rows=ROWS, group_by=("g",), **extra):
    # Every aggregate gets its own alias: the default output name is
    # fn_column, which two forms of one aggregate (plain and DISTINCT) share.
    for i, a in enumerate(aggs):
        a.setdefault("alias", f"a{i}")
    c = {"name": name, "columns": cols, "rows": rows,
         "groupBy": list(group_by), "aggs": aggs}
    c.update(extra)
    return c


def agg(column, fn, *args, **kw):
    a = {"column": column, "fn": fn}
    if args:
        a["args"] = list(args)
    a.update(kw)
    return a


def col(name):
    return {"column": name}


def lcg_pairs(n):
    xs, ys, x = [], [], 987654321
    for _ in range(n):
        x = (1103515245 * x + 12345) % (2 ** 31)
        u = x / 2 ** 31
        x = (1103515245 * x + 12345) % (2 ** 31)
        v = x / 2 ** 31
        xs.append(round(u * 100 - 50, 6))
        ys.append(round(0.7 * (u * 100 - 50) + v * 30, 6))
    return xs, ys


_px, _py = lcg_pairs(40)

CASES += [
    case("distinct_counts_sums", [
        agg("x", "count", distinct=True), agg("x", "count"),
        agg("x", "sum", distinct=True), agg("x", "sum"),
        agg("x", "avg", distinct=True), agg("x", "avg"),
        agg("d", "sum", distinct=True), agg("d", "avg", distinct=True),
        agg("x", "try_sum", distinct=True), agg("d", "try_avg", distinct=True),
        agg("x", "approx_count_distinct"),
    ]),
    case("distinct_multi_column_count", [
        agg("x", "count", col("y"), distinct=True),
        agg("x", "count", col("y")),
        agg("x", "count", col("y"), col("s"), distinct=True),
        agg("s", "count", col("g"), distinct=True),
    ]),
    case("distinct_moments_and_bits", [
        agg("x", "var_samp", distinct=True), agg("x", "var_pop", distinct=True),
        agg("x", "stddev_samp", distinct=True), agg("d", "stddev_pop", distinct=True),
        agg("x", "median", distinct=True), agg("x", "bit_or", distinct=True),
        agg("x", "bit_xor", distinct=True), agg("x", "bit_and", distinct=True),
        agg("x", "skewness", distinct=True), agg("x", "kurtosis", distinct=True),
        agg("b", "bool_and", distinct=True), agg("b", "bool_or", distinct=True),
        agg("b", "count_if", distinct=True), agg("b", "count_if"),
        agg("x", "percentile_approx", 0.5, distinct=True),
    ]),
    case("distinct_collectors", [
        agg("x", "collect_list", distinct=True, unordered=True),
        agg("x", "collect_set", distinct=True),
        agg("x", "array_agg", distinct=True, unordered=True),
        agg("s", "listagg", ",", distinct=True, unordered=True),
        agg("s", "listagg", distinct=True, unordered=True),
        agg("x", "collect_list"),
    ]),
    case("distinct_on_empty_input", [
        agg("x", "count", distinct=True), agg("x", "sum", distinct=True),
    ], notNull="x", rows=[r for r in ROWS if r[1] is None]),
    case("empty_input_all_aggregates", [
        agg("x", "count"), agg("x", "sum"), agg("x", "try_sum"), agg("x", "avg"),
        agg("x", "max_by", col("y")), agg("b", "count_if"), agg("s", "listagg"),
        agg("x", "any_value"), agg("d", "corr", col("d")),
    ], notNull="x", rows=[r for r in ROWS if r[1] is None]),

    case("max_by_min_by_ties_and_nulls", [
        agg("v", "max_by", col("o")), agg("v", "min_by", col("o")),
        agg("vs", "max_by", col("o")), agg("vs", "min_by", col("o")),
        agg("v", "max_by", col("os")), agg("v", "min_by", col("os")),
        agg("v", "max_by", col("od")), agg("v", "min_by", col("od")),
        agg("o", "max_by", col("v")), agg("o", "min_by", col("v")),
    ], cols=[{"name": "g", "type": "string"}, {"name": "v", "type": "bigint"},
             {"name": "o", "type": "bigint"}, {"name": "vs", "type": "string"},
             {"name": "os", "type": "string"}, {"name": "od", "type": "double"}],
        rows=[
            # a: three rows tie for the max, two for the min
            ["a", 1, 5, "one", "m", 0.5], ["a", 2, 5, "two", "m", 0.5],
            ["a", 3, 5, "three", "m", 0.5], ["a", 4, 1, "four", "k", 0.25],
            ["a", 5, 1, "five", "k", 0.25],
            # b: the only ordering value is null, so nothing is selectable
            ["b", 9, None, "nine", None, None],
            # c: a null value with the winning ordering, then a tie that wins it back
            ["c", None, 7, None, "z", 7.0], ["c", 8, 7, "eight", "z", 7.0],
            # d: the best ordering carries a null value, and it is returned
            ["d", None, 9, None, "y", 9.0], ["d", 6, 3, "six", "a", 3.0],
            # e: NaN orders above every double
            ["e", 1, 1, "x1", "p", "NaN"],
            ["e", 2, 2, "x2", "q", 100.0],
        ]),
    case("max_by_ordering_column_before_value", [
        agg("o", "max_by", col("v")), agg("o", "min_by", col("v")),
    ], cols=[{"name": "g", "type": "string"}, {"name": "v", "type": "bigint"},
             {"name": "o", "type": "bigint"}],
        rows=[["a", 1, 10], ["a", None, 20], ["a", 3, None], ["b", None, None]]),

    case("any_value_first_last_nulls", [
        agg("x", "any_value"), agg("x", "any_value", True), agg("x", "any_value", False),
        agg("x", "first"), agg("x", "first", True), agg("x", "first", False),
        agg("x", "last"), agg("x", "last", True), agg("x", "last", False),
        agg("s", "any_value", True), agg("s", "first"), agg("s", "last"),
    ], cols=[{"name": "g", "type": "string"}, {"name": "x", "type": "bigint"},
             {"name": "s", "type": "string"}],
        rows=[["a", None, None], ["a", 1, "a"], ["a", 2, "b"], ["a", None, None],
              ["b", None, None], ["b", None, None],
              ["c", 3, "c"], ["d", None, "d"], ["d", 4, None]]),

    case("count_if_edges", [
        agg("b", "count_if"), agg("b", "count_if", distinct=True),
        agg("b", "count"), agg("b", "approx_count_distinct"),
    ], cols=[{"name": "g", "type": "string"}, {"name": "b", "type": "boolean"}],
        rows=[["a", True], ["a", True], ["a", False], ["a", None],
              ["n", None], ["n", None], ["f", False], ["t", True]]),

    case("listagg_delimiter_edges", [
        agg("s", "listagg"), agg("s", "listagg", ","), agg("s", "listagg", ", "),
        agg("s", "string_agg", "|"), agg("s", "listagg", ""), agg("s", "listagg", None),
        agg("s", "listagg", "'"), agg("s", "listagg", "\\"), agg("n", "listagg", "-"),
        agg("n", "listagg"),
    ], cols=[{"name": "g", "type": "string"}, {"name": "s", "type": "string"},
             {"name": "n", "type": "bigint"}],
        rows=[
            ["a", "x", 1], ["a", None, None], ["a", "y", -2],   # nulls are skipped
            ["b", None, None],                                   # nothing to join: NULL
            ["c", "", 0],                                        # one empty string: '' not NULL
            ["d", "", 0], ["d", "", 0],                          # delimiter between empties
            ["e", "a,b", 5], ["e", "c", 6],                      # delimiter inside a value
            ["f", "solo", None],
        ]),
    case("string_agg_input_order", [
        agg("s", "listagg", "/"), agg("s", "string_agg", "/"),
        agg("s", "array_agg"),
    ], cols=[{"name": "g", "type": "string"}, {"name": "s", "type": "string"}],
        rows=[["a", "z"], ["a", "m"], ["a", "z"], ["a", "b"], ["b", None]]),
    case("array_agg_is_collect_list", [
        agg("x", "array_agg"), agg("x", "collect_list"),
        agg("s", "array_agg"), agg("b", "array_agg"),
    ]),
    case("approx_percentile_alias", [
        agg("v", "approx_percentile", 0.5), agg("v", "percentile_approx", 0.5),
        agg("v", "approx_percentile", 0.5, 100), agg("v", "approx_percentile", 0.9, 10),
        agg("v", "approx_percentile", 0.0), agg("v", "approx_percentile", 1.0),
    ], cols=[{"name": "g", "type": "string"}, {"name": "v", "type": "double"}],
        rows=[["k", v] for v in spread(300)] + [["k", None], ["z", None]]),

    case("try_sum_try_avg_overflow", [
        agg("v", "try_sum"), agg("v", "try_avg"), agg("v", "avg"),
        agg("v", "count"), agg("v", "max"),
    ], cols=[{"name": "g", "type": "string"}, {"name": "v", "type": "bigint"}],
        rows=[
            ["over", BIG], ["over", 1],             # past int64: NULL
            ["fits", 5], ["fits", None],
            ["cancel", BIG], ["cancel", 5], ["cancel", -BIG],  # overflowed midway
            ["under", -BIG], ["under", -5],          # below int64
            ["nul", None],
            ["exact", 9007199254740993], ["exact", 2],  # beyond 2^53: exact sum
            ["edge", BIG - 1], ["edge", 1],          # lands exactly on the limit
        ]),
    case("sum_exact_integers", [
        agg("v", "sum"), agg("v", "sum", distinct=True), agg("v", "try_sum"),
    ], cols=[{"name": "g", "type": "string"}, {"name": "v", "type": "bigint"}],
        rows=[["exact", 9007199254740993], ["exact", 2],
              ["edge", BIG - 1], ["edge", 1],
              ["neg", -BIG], ["neg", 0],
              ["nul", None]]),

    case("corr_covar_family", [
        agg("a", "corr", col("b")), agg("a", "covar_pop", col("b")),
        agg("a", "covar_samp", col("b")),
        agg("b", "corr", col("a")), agg("a", "corr", col("a")),
    ], cols=[{"name": "g", "type": "string"}, {"name": "a", "type": "double"},
             {"name": "b", "type": "double"}],
        rows=[["lin", 1, 2], ["lin", 2, 4], ["lin", 3, 6], ["lin", 4, 8],
              ["neg", 1, 4], ["neg", 2, 3], ["neg", 3, 2],
              ["one", 1, 1],
              ["two", 1, 5], ["two", 2, 9],
              ["nulls", 1, None], ["nulls", None, 2], ["nulls", 3, 3], ["nulls", 4, 5],
              ["none", None, None],
              ["big", 1e9, 2e9], ["big", 1e9 + 1, 2e9 + 3], ["big", 1e9 + 2, 2e9 + 4]]
             + [["spread", a, b] for a, b in zip(_px, _py)]),
    # DISTINCT feeds a two-column aggregate its distinct pairs in Spark's
    # shuffle order, and the co-moments are order-sensitive in the last digits
    # on ill-conditioned data (a column around 1e9 differs in the ninth digit),
    # so this case keeps to well-conditioned groups, with duplicate pairs.
    case("corr_covar_distinct", [
        agg("a", "corr", col("b"), distinct=True),
        agg("a", "covar_pop", col("b"), distinct=True),
        agg("a", "covar_samp", col("b"), distinct=True),
        agg("a", "corr", col("b")),
    ], cols=[{"name": "g", "type": "string"}, {"name": "a", "type": "double"},
             {"name": "b", "type": "double"}],
        rows=[["dup", 1, 2], ["dup", 1, 2], ["dup", 2, 5], ["dup", 3, 4], ["dup", 3, 4],
              ["nulls", 1, None], ["nulls", None, 2], ["nulls", 3, 3], ["nulls", 4, 5],
              ["one", 2, 2], ["none", None, None]]),
    case("corr_int_columns", [
        agg("a", "corr", col("b")), agg("a", "covar_pop", col("b")),
        agg("a", "covar_samp", col("b")),
    ], cols=[{"name": "g", "type": "string"}, {"name": "a", "type": "bigint"},
             {"name": "b", "type": "bigint"}],
        rows=[["k", 1, 3], ["k", 2, 5], ["k", 4, 4], ["k", 8, 1], ["k", None, 7]]),
]

# Queries Spark rejects: this engine must reject them too.
_REJECTED = [
    ("mode_distinct", agg("s", "mode", distinct=True)),
    ("sum_overflow_plain", agg("v", "sum")),
    ("sum_overflow_distinct", agg("v", "sum", distinct=True)),
    ("sum_overflow_cancels_midway", agg("v", "sum")),
    ("count_if_of_integers", agg("x", "count_if")),
    ("corr_constant_column", agg("d", "corr", col("y"))),
    ("any_value_second_arg_is_a_column", agg("x", "any_value", col("y"))),
    ("any_value_second_arg_not_boolean", agg("x", "any_value", 1)),
    ("first_second_arg_not_boolean", agg("x", "first", "yes")),
    ("max_by_without_ordering", agg("x", "max_by")),
    ("max_by_unknown_ordering_column", agg("x", "max_by", col("nope"))),
    ("corr_without_second_column", agg("x", "corr")),
    ("corr_over_text", agg("s", "corr", col("x"))),
    ("listagg_column_delimiter", agg("s", "listagg", col("g"))),
    ("listagg_two_delimiters", agg("s", "listagg", ",", ";")),
    ("try_sum_of_booleans", agg("b", "try_sum")),
    ("try_avg_of_booleans", agg("b", "try_avg")),
    ("try_sum_two_arguments", agg("x", "try_sum", col("y"))),
    ("sum_of_text", agg("s", "sum")),
    ("count_if_two_arguments", agg("b", "count_if", col("b"))),
    ("avg_with_an_argument", agg("x", "avg", 0.5)),
    ("percentile_approx_without_percentage", agg("d", "approx_percentile")),
    ("approx_percentile_out_of_range", agg("d", "approx_percentile", 1.5)),
]
_OVER = [["a", BIG], ["a", 1], ["b", 2]]
_OVER_CANCEL = [["a", BIG], ["a", 5], ["a", -BIG]]
for _name, _a in _REJECTED:
    if _name.startswith("sum_overflow"):
        CASES.append(case(_name, [_a], expect="error",
                          cols=[{"name": "g", "type": "string"}, {"name": "v", "type": "bigint"}],
                          rows=_OVER_CANCEL if "cancels" in _name else _OVER))
    elif _name == "corr_constant_column":
        # Spark in ANSI mode divides by zero where a column has no spread.
        CASES.append(case(_name, [_a], expect="error",
                          rows=[["a", 1, 1, 5.0, "p", True], ["a", 2, 2, 5.0, "p", True]]))
    elif _name == "sum_of_text":
        CASES.append(case(_name, [_a], expect="error",
                          rows=[["a", 1, 1, 1.0, "not a number", True]]))
    else:
        CASES.append(case(_name, [_a], expect="error"))

# Queries Spark accepts and this engine refuses by choice, each with the typed
# error it gives. DISTINCT on min/max changes nothing; on first/last/any_value/
# max_by/min_by it depends on which equal input the shuffle delivers first.
for _fn, _extra in [("min", ()), ("max", ()), ("first", ()), ("last", ()),
                    ("any_value", ()), ("max_by", (col("y"),)), ("min_by", (col("y"),))]:
    CASES.append(case(f"refuses_{_fn}_distinct", [agg("x", _fn, *_extra, distinct=True)],
                      goRefuses="DISTINCT_UNSUPPORTED"))
CASES += [
    case("refuses_listagg_within_group", [
        agg("s", "listagg", ",", withinGroup=["s"])], goRefuses="WITHIN_GROUP_UNSUPPORTED"),
    case("refuses_listagg_within_group_no_delimiter", [
        agg("s", "listagg", withinGroup=["x"])], goRefuses="WITHIN_GROUP_UNSUPPORTED"),
    case("refuses_min_by_literal_ordering", [agg("x", "min_by", 3)],
         goRefuses="INVALID_ARGUMENT"),
    case("refuses_listagg_numeric_delimiter", [agg("s", "listagg", 5)],
         goRefuses="DATATYPE_MISMATCH"),
    case("refuses_max_by_array_form", [
        agg("x", "max_by", col("y"), 2)], goRefuses="WRONG_NUM_ARGS"),
    case("refuses_sum_of_numeric_text", [agg("s", "sum")], goRefuses="DATATYPE_MISMATCH",
         rows=[["a", 1, 1, 1.0, "12", True], ["a", 1, 1, 1.0, "30", True]]),
]


# Decimals wider than 18 digits, and narrow ones whose totals pass 18: sum is
# decimal(p+10,s) and avg decimal(p+4,s+4), both capped at 38, so a total is
# exact until it passes its type, where plain sum raises and try_sum is null.
# Cells are text so no digit passes through a double on the way in. No value
# is below 1e-7: pyspark hands one to Python in exponent form with a trailing
# zero (1.00E-10 for 1E-10), an artefact of the bridge rather than of Spark.
def wide_rows():
    vals = ["12345678901234567890.0123456789", "-98765432109876543210.9876543210",
            "0.1000000001", None, "99999999999999999999.9999999999",
            "-0.5000000000", "27.1828182845"]
    return [["k" if i % 2 else "z", v] for i, v in enumerate(vals)] + [["k", "1.0000000000"]]


def lcg_decimals(n, digits, scale, seed=24680):
    out, x = [], seed
    for _ in range(n):
        x = (1103515245 * x + 12345) % (2 ** 31)
        u = (x * 2654435761) % (10 ** digits)
        sign = "-" if x % 5 == 0 else ""
        text = str(u).rjust(scale + 1, "0")
        out.append(sign + text[:-scale] + "." + text[-scale:] if scale else sign + text)
    return out


DEC38 = [{"name": "g", "type": "string"}, {"name": "v", "type": "decimal(38,10)"}]
DEC18 = [{"name": "g", "type": "string"}, {"name": "v", "type": "decimal(18,2)"}]
DEC38_0 = [{"name": "g", "type": "string"}, {"name": "v", "type": "decimal(38,0)"}]
CASES += [
    case("decimal38_sum_avg_min_max", [
        agg("v", "sum"), agg("v", "avg"), agg("v", "min"), agg("v", "max"),
        agg("v", "count"), agg("v", "try_sum"), agg("v", "try_avg")],
        cols=DEC38, rows=wide_rows()),
    # Totals past an int64 on the vector path: many rows, few groups.
    case("decimal18_totals_past_int64", [
        agg("v", "sum"), agg("v", "avg"), agg("v", "try_sum"), agg("v", "min"), agg("v", "max")],
        cols=DEC18, rows=[["g%d" % (i % 3), "9999999999999999.99" if i % 4 else "-12345678901234.56"]
                          for i in range(240)]),
    case("decimal38_spread_by_group", [
        agg("v", "sum"), agg("v", "avg"), agg("v", "min"), agg("v", "max")],
        cols=DEC38, rows=[["g%d" % (i % 5), v] for i, v in enumerate(lcg_decimals(400, 28, 10))]),
    case("decimal38_sum_overflows", [agg("v", "sum")], expect="error",
         cols=DEC38_0, rows=[["k", "9" * 38], ["k", "9" * 38]]),
    case("decimal38_try_sum_overflow_is_null", [agg("v", "try_sum"), agg("v", "count")],
         cols=DEC38_0, rows=[["k", "9" * 38], ["k", "9" * 38], ["z", "1"]]),
]

def main():
    print(json.dumps(CASES, indent=1))


if __name__ == "__main__":
    main()
