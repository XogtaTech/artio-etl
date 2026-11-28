#!/usr/bin/env python3
"""Generate the UI's transform registry from what the Go engine actually runs.

The registry was written for the PySpark engine and listed all 410 functions
its JVM offers. This engine executes 197 of them; offering the rest in the
picker produced documents that pass every client-side check and then fail at
run time with UNKNOWN_TRANSFORM — the exact failure a designer exists to
prevent. So the catalog is generated: the Spark metadata (descriptions, argument
shapes) is kept for the functions this engine implements, and everything else
is dropped rather than offered.

Usage:
    DUMP_TRANSFORMS=/tmp/go_functions.txt \
        go test ./internal/transforms/ -run TestDumpNames > /dev/null
    python3 scripts/gen_ui_registry.py /tmp/go_functions.txt

The dump step is why this is a script and not a build-time filter: the list
comes from the binary, not from grepping register( calls, which cannot see the
loop registrations.
"""
import json
import sys

REGISTRY_IN = "schemas/transform-registry.spark.json"
REGISTRY_OUT = "schemas/transform-registry.json"

# Functions this engine registers but the Spark metadata has no entry for.
# Descriptions match the behaviour implemented in internal/transforms, not a
# reading of Spark's docs.
EXTRA = [
    {"name": "like", "group": "string",
     "description": "SQL LIKE as a function: % matches any run, _ any one character, backslash (or the optional escape argument) makes the next character literal.",
     "returnType": "boolean",
     "arguments": [{"name": "pattern", "kind": "literal", "types": ["string"], "required": True},
                   {"name": "escape", "kind": "literal", "types": ["string"], "required": False}]},
    {"name": "ilike", "group": "string",
     "description": "Case-insensitive LIKE; same pattern and escape rules as like.",
     "returnType": "boolean",
     "arguments": [{"name": "pattern", "kind": "literal", "types": ["string"], "required": True},
                   {"name": "escape", "kind": "literal", "types": ["string"], "required": False}]},
    {"name": "div", "group": "math",
     "description": "Integral division, truncating toward zero; a zero divisor raises.",
     "returnType": "integer",
     "arguments": [{"name": "divisor", "kind": "any", "types": ["number"], "required": True}]},
    {"name": "random", "group": "generator",
     "description": "Alias of rand. Requires a seed argument: a seeded stream is Spark's own generator, an unseeded call is refused as not reproducible.",
     "returnType": "number",
     "arguments": [{"name": "seed", "kind": "literal", "types": ["integer"], "required": True}]},
    {"name": "localtimestamp", "group": "datetime",
     "description": "The instant the run started, as a timestamp (the session zone is pinned to UTC).",
     "returnType": "timestamp", "arguments": []},
    {"name": "timestampadd", "group": "datetime",
     "description": "Adds a quantity of a unit (YEAR, QUARTER, MONTH, WEEK, DAY, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND) to the timestamp column: timestampadd(ts, 'DAY', 3). The owning column is the timestamp.",
     "returnType": "timestamp",
     "arguments": [{"name": "unit", "kind": "literal", "types": ["string"], "required": True},
                   {"name": "quantity", "kind": "literal", "types": ["integer"], "required": True}]},
    {"name": "timestampdiff", "group": "datetime",
     "description": "Whole units from the owning timestamp column to the end timestamp: timestampdiff(start, 'DAY', end).",
     "returnType": "integer",
     "arguments": [{"name": "unit", "kind": "literal", "types": ["string"], "required": True},
                   {"name": "end", "kind": "any", "types": ["timestamp", "date", "string"], "required": True}]},
    {"name": "array_transform", "group": "array",
     "description": "Applies a named function to every element. Takes a function name rather than a lambda: array_transform(items, 'upper'). A null element is passed to the function like any other value.",
     "returnType": "array",
     "arguments": [{"name": "function", "kind": "literal", "types": ["string"], "required": True},
                   {"name": "more", "kind": "literal", "types": ["any"], "required": False, "variadic": True}]},
    {"name": "array_filter", "group": "array",
     "description": "Keeps the elements a named predicate answers true for. Only true keeps an element, so a predicate answering null drops it.",
     "returnType": "array",
     "arguments": [{"name": "predicate", "kind": "literal", "types": ["string"], "required": True},
                   {"name": "more", "kind": "literal", "types": ["any"], "required": False, "variadic": True}]},
    {"name": "exists", "group": "array",
     "description": "True if a named predicate answers true for any element, null if none did and one answered null, else false: exists(items, 'isnull'). Takes a function name rather than a lambda.",
     "returnType": "boolean",
     "arguments": [{"name": "function", "kind": "literal", "types": ["string"], "required": True},
                   {"name": "more", "kind": "literal", "types": ["any"], "required": False, "variadic": True}]},
    {"name": "forall", "group": "array",
     "description": "False if a named predicate answers false for any element, null if none did and one answered null, else true (an empty array is true). Takes a function name rather than a lambda.",
     "returnType": "boolean",
     "arguments": [{"name": "function", "kind": "literal", "types": ["string"], "required": True},
                   {"name": "more", "kind": "literal", "types": ["any"], "required": False, "variadic": True}]},
    {"name": "zip_with", "group": "array",
     "description": "Combines two arrays element by element with a named function fn(left, right); the shorter side is padded with null: zip_with(a, b, 'concat').",
     "returnType": "array",
     "arguments": [{"name": "other", "kind": "any", "types": ["array"], "required": True},
                   {"name": "function", "kind": "literal", "types": ["string"], "required": True},
                   {"name": "more", "kind": "literal", "types": ["any"], "required": False, "variadic": True}]},
    {"name": "map_filter", "group": "map",
     "description": "Keeps the entries a named predicate fn(key, value) answers true for; null drops the entry.",
     "returnType": "map",
     "arguments": [{"name": "function", "kind": "literal", "types": ["string"], "required": True},
                   {"name": "more", "kind": "literal", "types": ["any"], "required": False, "variadic": True}]},
    {"name": "transform_keys", "group": "map",
     "description": "Replaces each key with fn(key, value). A null key is NULL_MAP_KEY and a repeated key is DUPLICATED_MAP_KEY.",
     "returnType": "map",
     "arguments": [{"name": "function", "kind": "literal", "types": ["string"], "required": True},
                   {"name": "more", "kind": "literal", "types": ["any"], "required": False, "variadic": True}]},
    {"name": "transform_values", "group": "map",
     "description": "Replaces each value with fn(key, value).",
     "returnType": "map",
     "arguments": [{"name": "function", "kind": "literal", "types": ["string"], "required": True},
                   {"name": "more", "kind": "literal", "types": ["any"], "required": False, "variadic": True}]},
    {"name": "array_aggregate", "group": "array",
     "description": "Folds the array through a named function called as fn(accumulator, element), starting from the given value. An empty array answers the start; a null element propagates through the accumulator.",
     "returnType": "any",
     "arguments": [{"name": "function", "kind": "literal", "types": ["string"], "required": True},
                   {"name": "start", "kind": "literal", "types": ["any"], "required": True},
                   {"name": "more", "kind": "literal", "types": ["any"], "required": False, "variadic": True}]},
    {"name": "try_cast", "group": "conversion",
     "description": "Converts to the named type, answering null on input it cannot read. Where cast raises (Spark 4 runs ANSI on), try_cast answers null. Types: string, boolean/bool, int/integer, bigint/long, double, float, decimal(p,s), date, timestamp.",
     "returnType": "any",
     "arguments": [{"name": "type", "kind": "literal", "types": ["string"], "required": True}]},
    {"name": "get_json_object", "group": "json",
     "description": "Extracts a value from a JSON payload by path ($.a.b, $.list[0], $.list[*]). Strings render bare; missing paths answer null.",
     "returnType": "string",
     "arguments": [{"name": "path", "kind": "literal", "types": ["string"], "required": True}]},
    {"name": "json_array_length", "group": "json",
     "description": "Length of the payload's top-level JSON array; -1 when the payload is not an array.",
     "returnType": "integer", "arguments": []},
    {"name": "array_sort", "group": "array",
     "description": "Sorts the array's elements ascending; nulls last.",
     "returnType": "array", "arguments": []},
    {"name": "hash", "group": "hash",
     "description": "Spark's keyed Murmur3 hash: seed 42, each argument folded in turn. Bit-exact with Spark for strings and BIGINT columns.",
     "returnType": "integer",
     "arguments": [{"name": "more", "kind": "literal-or-column", "types": ["any"], "required": False, "variadic": True}]},
    {"name": "xxhash64", "group": "hash",
     "description": "Spark's keyed XXH64 hash: seed 42, each argument folded in turn. Bit-exact with Spark for strings and BIGINT columns.",
     "returnType": "integer",
     "arguments": [{"name": "more", "kind": "literal-or-column", "types": ["any"], "required": False, "variadic": True}]},
    {"name": "convert_tz", "group": "datetime",
     "description": "Converts a timestamp from one named zone to another.",
     "returnType": "timestamp",
     "arguments": [{"name": "fromTz", "kind": "literal", "types": ["string"], "required": True},
                   {"name": "toTz", "kind": "literal", "types": ["string"], "required": True}]},
    {"name": "current_date", "group": "datetime",
     "description": "Today's date in the run's pinned UTC session. Nondeterministic across runs by nature.",
     "returnType": "date", "arguments": []},
    {"name": "current_timestamp", "group": "datetime",
     "description": "Now, in the run's pinned UTC session. Nondeterministic across runs by nature.",
     "returnType": "timestamp", "arguments": []},
    {"name": "mod", "group": "math",
     "description": "Remainder following the dividend's sign; null for a zero divisor.",
     "returnType": "integer",
     "arguments": [{"name": "divisor", "kind": "literal-or-column", "types": ["integer", "number"], "required": True}]},
    {"name": "now", "group": "datetime",
     "description": "Alias of current_timestamp.", "returnType": "timestamp", "arguments": []},
    {"name": "rand", "group": "generator",
     "description": "Uniform random in [0, 1). Nondeterministic across runs by design.",
     "returnType": "number", "arguments": []},
    {"name": "randn", "group": "generator",
     "description": "Standard normal random draw. Nondeterministic across runs by design.",
     "returnType": "number", "arguments": []},
    {"name": "sha256", "group": "hash",
     "description": "SHA-256 digest as hex. Spell it sha2(expr, 256) for documents both engines read.",
     "returnType": "string", "arguments": []},
    {"name": "shiftleft", "group": "math",
     "description": "Bitwise left shift of the column by the given positions.",
     "returnType": "integer",
     "arguments": [{"name": "positions", "kind": "literal-or-column", "types": ["integer"], "required": True}]},
    {"name": "shiftright", "group": "math",
     "description": "Arithmetic right shift of the column by the given positions.",
     "returnType": "integer",
     "arguments": [{"name": "positions", "kind": "literal-or-column", "types": ["integer"], "required": True}]},
    {"name": "shiftrightunsigned", "group": "math",
     "description": "Logical right shift: the sign bit moves like any other.",
     "returnType": "integer",
     "arguments": [{"name": "positions", "kind": "literal-or-column", "types": ["integer"], "required": True}]},
    {"name": "uuid", "group": "generator",
     "description": "Random v4 UUID per row. Nondeterministic across runs by design.",
     "returnType": "string", "arguments": []},
]

IGNORE_NULLS = [{"name": "ignoreNulls", "kind": "literal", "types": ["boolean"], "required": False}]
SECOND_COLUMN = [{"name": "other", "kind": "column", "types": ["any"], "required": True}]
NUMERIC_COLUMN = [{"name": "other", "kind": "column", "types": ["integer", "number"], "required": True}]
PERCENTILE = [{"name": "percentage", "kind": "literal", "types": ["number"], "required": True},
              {"name": "accuracy", "kind": "literal", "types": ["number"], "required": False}]

AGGREGATES = [
    ("any_value", "Some value of the column in each group: the first row's, or with ignoreNulls the first non-null one.", "any", ["any"], IGNORE_NULLS),
    ("approx_percentile", "Alias of percentile_approx.", "any", ["integer", "number"], PERCENTILE),
    ("array_agg", "Alias of collect_list.", "array", ["any"]),
    ("corr", "Pearson correlation of two numeric columns, over the rows where both are present; null for one pair, and DIVIDE_BY_ZERO when a column has no spread, as Spark in ANSI mode.", "number", ["integer", "number"], NUMERIC_COLUMN),
    ("count_if", "Counts the rows of a boolean column that are true; zero, not null, for an empty group.", "integer", ["boolean"]),
    ("covar_pop", "Population covariance of two numeric columns, over the rows where both are present.", "number", ["integer", "number"], NUMERIC_COLUMN),
    ("covar_samp", "Sample covariance of two numeric columns, over the rows where both are present; null below two pairs.", "number", ["integer", "number"], NUMERIC_COLUMN),
    ("listagg", "Joins the group's non-null values in input order with an optional literal delimiter; null for a group with no values. WITHIN GROUP ordering is refused.", "string", ["string", "integer", "boolean"],
     [{"name": "delimiter", "kind": "literal", "types": ["string"], "required": False}]),
    ("max_by", "The column's value in the row where the ordering column is largest; ties go to the later row, null orderings are ignored.", "any", ["any"], SECOND_COLUMN),
    ("min_by", "The column's value in the row where the ordering column is smallest; ties go to the later row, null orderings are ignored.", "any", ["any"], SECOND_COLUMN),
    ("string_agg", "Alias of listagg.", "string", ["string", "integer", "boolean"],
     [{"name": "delimiter", "kind": "literal", "types": ["string"], "required": False}]),
    ("try_avg", "Mean of the column across each group; null instead of an error when an exact total overflows.", "number", ["integer", "number"]),
    ("try_sum", "Adds the column across each group; null instead of ARITHMETIC_OVERFLOW when the total passes the type.", "number", ["integer", "number"]),
    ("any", "True when any non-null value in the group is true.", "boolean", ["any"]),
    ("approx_count_distinct", "Exact count of distinct values — an honest superset of the estimate its name promises.", "integer", ["any"]),
    ("avg", "Mean of the column across each group, ignoring nulls. Raises on a decimal total past the exact range.", "number", ["integer", "number"]),
    ("bit_and", "Bitwise AND of the group's integer values.", "integer", ["integer"]),
    ("bit_or", "Bitwise OR of the group's integer values.", "integer", ["integer"]),
    ("bit_xor", "Bitwise XOR of the group's integer values.", "integer", ["integer"]),
    ("bool_and", "True only when every non-null value in the group is true.", "boolean", ["boolean"]),
    ("bool_or", "True when any non-null value in the group is true.", "boolean", ["boolean"]),
    ("collect_list", "Collects the group's non-null values into an array, keeping duplicates and input order.", "array", ["any"]),
    ("percentile_approx",
     "Approximate percentile over the group, using the same Greenwald-Khanna sketch as Spark. "
     "The percentage is in [0,1]; accuracy is the reciprocal of the relative error the sketch holds "
     "to, defaulting to 10000. Returns the input column's own type.",
     "any", ["integer", "number"], PERCENTILE),
    ("collect_set", "Collects the group's distinct non-null values into an array, in first-seen order.", "array", ["any"]),
    ("count", "Counts the rows in each group where the column is not null; further column arguments count rows where all are present, as count(a, b).", "integer", ["any"],
     [{"name": "more", "kind": "column", "types": ["any"], "required": False, "variadic": True}]),
    ("every", "True only when every non-null value in the group is true.", "boolean", ["boolean"]),
    ("first", "The group's first value; a null first row answers null unless ignoreNulls is true.", "any", ["any"], IGNORE_NULLS),
    ("kurtosis", "Excess kurtosis over the biased central moments, as Spark; null for an empty group or one with no spread.", "number", ["integer", "number"]),
    ("last", "The group's last value; a null last row answers null unless ignoreNulls is true.", "any", ["any"], IGNORE_NULLS),
    ("max", "Largest value of the column in each group.", "any", ["any"]),
    ("median", "Middle value after sorting, or the mean of the middle pair.", "number", ["integer", "number"]),
    ("min", "Smallest value of the column in each group.", "any", ["any"]),
    ("mode", "Most frequent value in the group; ties resolve to the first value that reached the winning count.", "any", ["any"]),
    ("skewness", "Skewness over the biased central moments, as Spark; null for an empty group or one with no spread.", "number", ["integer", "number"]),
    ("stddev", "Sample standard deviation across each group.", "number", ["integer", "number"]),
    ("stddev_pop", "Population standard deviation across each group.", "number", ["integer", "number"]),
    ("stddev_samp", "Sample standard deviation across each group.", "number", ["integer", "number"]),
    ("sum", "Adds the column across each group. An integer column sums exactly and raises ARITHMETIC_OVERFLOW past int64; decimal sums exactly.", "number", ["integer", "number"]),
    ("variance", "Sample variance across each group.", "number", ["integer", "number"]),
    ("var_pop", "Population variance across each group.", "number", ["integer", "number"]),
    ("var_samp", "Sample variance across each group.", "number", ["integer", "number"]),
]


def main() -> None:
    names_file = sys.argv[1]
    go_names = {line.strip() for line in open(names_file) if line.strip()}

    spark = json.load(open(REGISTRY_IN))
    by_name = {f["name"]: f for f in spark["functions"]}

    kept, dropped = [], []
    for name in sorted(go_names):
        if name in by_name:
            kept.append(by_name[name])
            continue
        extra = [e for e in EXTRA if e["name"] == name]
        if extra:
            kept.append(extra[0])
        else:
            dropped.append(name)

    WINDOW_FUNCTIONS = [
        {"name": "row_number", "group": "window",
         "description": "Position of the row within its partition, 1-based, in the declared order.",
         "returnType": "integer", "arguments": [], "enabled": True, "windowOnly": True},
        {"name": "rank", "group": "window",
         "description": "Rank with gaps: tied rows share a rank, the next rank skips.",
         "returnType": "integer", "arguments": [], "enabled": True, "windowOnly": True},
        {"name": "dense_rank", "group": "window",
         "description": "Rank without gaps: tied rows share, the next continues.",
         "returnType": "integer", "arguments": [], "enabled": True, "windowOnly": True},
        {"name": "percent_rank", "group": "window",
         "description": "Rank scaled to [0, 1] within the partition.",
         "returnType": "number", "arguments": [], "enabled": True, "windowOnly": True},
        {"name": "cume_dist", "group": "window",
         "description": "Fraction of the partition at or below this row's peer group.",
         "returnType": "number", "arguments": [], "enabled": True, "windowOnly": True},
        {"name": "ntile", "group": "window",
         "description": "Bucket number of the row when the partition is split into n even buckets.",
         "returnType": "integer",
         "arguments": [{"name": "buckets", "kind": "literal", "types": ["integer"], "required": True}],
         "enabled": True, "windowOnly": True},
        {"name": "lag", "group": "window",
         "description": "The value N positions before this row in the partition's order.",
         "returnType": "any",
         "arguments": [{"name": "offset", "kind": "literal", "types": ["integer"], "required": False},
                       {"name": "default", "kind": "literal-or-column", "types": ["any"], "required": False}],
         "enabled": True, "windowOnly": True},
        {"name": "lead", "group": "window",
         "description": "The value N positions after this row in the partition's order.",
         "returnType": "any",
         "arguments": [{"name": "offset", "kind": "literal", "types": ["integer"], "required": False},
                       {"name": "default", "kind": "literal-or-column", "types": ["any"], "required": False}],
         "enabled": True, "windowOnly": True},
        {"name": "first_value", "group": "window",
         "description": "The first value of the ordered partition. Spark's default frame (range between unbounded preceding and current row): always the partition's first row; with ignoreNulls it takes the first value that is not null among the rows the frame has reached.",
         "returnType": "any",
         "arguments": [{"name": "ignoreNulls", "kind": "literal", "types": ["boolean"], "required": False}],
         "enabled": True, "windowOnly": True},
        {"name": "last_value", "group": "window",
         "description": "The last value of the current row's peer group in the ordered partition, which is the row's own value when nothing ties it (Spark's default frame, range between unbounded preceding and current row); with ignoreNulls it takes the last value that is not null among the rows the frame has reached.",
         "returnType": "any",
         "arguments": [{"name": "ignoreNulls", "kind": "literal", "types": ["boolean"], "required": False}],
         "enabled": True, "windowOnly": True},
        {"name": "nth_value", "group": "window",
         "description": "The value at position n of the ordered partition, null until the row's frame (the partition's start through its last peer) has reached position n; with ignoreNulls position counts only values that are not null.",
         "returnType": "any",
         "arguments": [{"name": "position", "kind": "literal", "types": ["integer"], "required": True},
                       {"name": "ignoreNulls", "kind": "literal", "types": ["boolean"], "required": False}],
         "enabled": True, "windowOnly": True},
        {"name": "sum", "group": "window",
         "description": "Sum over the window frame: a running total through the current row's last peer when an orderBy is declared, the whole partition when not. Integers sum to bigint, doubles to double; null when the frame holds no value.",
         "returnType": "number", "arguments": [], "enabled": True, "windowOnly": True,
         "orderOptional": True, "inputTypes": ["integer", "number"]},
        {"name": "avg", "group": "window",
         "description": "Average over the window frame: running through the current row's last peer when an orderBy is declared, the whole partition when not. Always a double.",
         "returnType": "number", "arguments": [], "enabled": True, "windowOnly": True,
         "orderOptional": True, "inputTypes": ["integer", "number"]},
        {"name": "count", "group": "window",
         "description": "Count of non-null values over the window frame: running through the current row's last peer when an orderBy is declared, the whole partition when not.",
         "returnType": "integer", "arguments": [], "enabled": True, "windowOnly": True,
         "orderOptional": True, "inputTypes": ["any"]},
        {"name": "min", "group": "window",
         "description": "Minimum over the window frame: running through the current row's last peer when an orderBy is declared, the whole partition when not.",
         "returnType": "any", "arguments": [], "enabled": True, "windowOnly": True,
         "orderOptional": True, "inputTypes": ["integer", "number", "string", "date", "timestamp", "boolean"]},
        {"name": "max", "group": "window",
         "description": "Maximum over the window frame: running through the current row's last peer when an orderBy is declared, the whole partition when not.",
         "returnType": "any", "arguments": [], "enabled": True, "windowOnly": True,
         "orderOptional": True, "inputTypes": ["integer", "number", "string", "date", "timestamp", "boolean"]},
    ]
    known = {f["name"] for f in kept}
    for wf in WINDOW_FUNCTIONS:
        if wf["name"] not in known:
            kept.append(wf)

    out = {
        "version": spark.get("version"),
        "engine": "artio-etl",
        "note": (
            "Generated by scripts/gen_ui_registry.py from the Go engine's own "
            "registry dump. Function entries carry the shared metadata where it "
            "exists; aggregates are this engine's own list."
        ),
        "functions": kept,
        "aggregates": [
            # The fifth element is optional: only the aggregates that take
            # arguments carry them, and an entry without stays the shape it was.
            {"name": a[0], "description": a[1], "returnType": a[2],
             "inputTypes": a[3], "enabled": True,
             **({"arguments": a[4]} if len(a) > 4 else {})}
            for a in AGGREGATES
        ],
    }
    json.dump(out, open(REGISTRY_OUT, "w"), indent=2)
    open(REGISTRY_OUT, "a").write("\n")

    print(f"kept {len(kept)} of {len(go_names)} registered functions")
    if dropped:
        print("no metadata for (added nothing — fix gen_ui_registry.py):")
        for name in dropped:
            print(f"  - {name}")


if __name__ == "__main__":
    main()
