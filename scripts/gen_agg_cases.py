#!/usr/bin/env python3
"""Generate the aggregate conformance cases: small deterministic datasets,
one per shape the aggregate family needs — numeric spread for the variance
and moment family, integers for bitwise, booleans for every/any, duplicates
for mode and approx_count_distinct."""
import json

CASES = [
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
