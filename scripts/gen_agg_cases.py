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


def main():
    print(json.dumps(CASES, indent=1))


if __name__ == "__main__":
    main()
