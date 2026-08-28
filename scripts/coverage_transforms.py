"""Partition the PySpark transform registry by what porting each function costs.

"410 functions" is one number hiding four very different problems, so counting
them together produces a plan that is wrong for most of them. The tiers below
are by *what the Go engine would have to acquire* to implement the function, not
by how hard the function itself looks.
"""
import json
import os
import subprocess
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# The Spark catalog this is measured against, vendored in schemas/ rather than
# read out of the PySpark engine's checkout: this repository has to be
# self-contained, and a report that silently stops working when a sibling
# folder moves is a report nobody can trust. Identical to that engine's
# transform-registry.json — same 410 functions, same Spark version.
REG = os.environ.get(
    "SPARK_REGISTRY", os.path.join(ROOT, "schemas", "transform-registry.spark.json")
)


def go_registry():
    """The Go side, asked of the engine rather than read from a file.

    This used to read a list dumped by hand into a temp directory, which froze
    the answer the day it was written: the report kept saying 140 while the
    registry grew past 240, and regenerating reproduced the stale number
    instead of correcting it. TestDumpNames writes what is actually
    registered — loop registrations included, which a grep cannot see — so ask
    it every run.
    """
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "go_fns.txt")
        subprocess.run(
            ["go", "test", "./internal/transforms/", "-run", "TestDumpNames"],
            cwd=ROOT,
            env={**os.environ, "DUMP_TRANSFORMS": path},
            check=True,
            capture_output=True,
        )
        with open(path) as fh:
            return {line.strip() for line in fh if line.strip()}


reg = json.load(open(REG))
fns = {f["name"]: f for f in reg["functions"]}
go_done = go_registry()

# --- Tier D: not scalar. These are window or sketch/aggregate functions; they
# do not map onto "a value per row" at all, so the transform layer is the wrong
# home for them regardless of language.
WINDOW = {
    "lag", "lead", "rank", "dense_rank", "row_number", "cume_dist",
    "percent_rank", "ntile", "nth_value", "grouping", "grouping_id",
    "window", "session_window", "window_time",
}
SKETCH_PREFIX = ("hll_", "kll_sketch_", "theta_", "tuple_sketch_", "tuple_union",
                 "tuple_difference", "tuple_intersection", "bitmap_")
SKETCH_EXTRA = {"approx_top_k_estimate", "schema_of_variant_agg"}

# --- Tier E: tied to the Spark runtime, a cluster, or a domain the engine does
# not model. Porting these is not a cost question, it is a "should not" answer.
RUNTIME = {
    "current_path", "sql_keywords", "collations", "collate", "collation",
    "python_worker_logs", "raise_error", "assert_true", "try_reflect",
    "range", "randstr", "uniform",
}
DOMAIN_PREFIX = ("st_", "vector_")

# --- Tier C: needs a type the frame does not have — arrays, maps, structs,
# variants — or a nested-format codec (JSON/XML/CSV/Avro/Protobuf). The blocker
# is the value model, not the function.
COMPLEX_PREFIX = (
    "array", "arrays_", "map_", "json_", "xpath", "variant_", "to_variant",
    "from_", "to_avro", "to_protobuf", "to_json", "to_csv", "to_xml",
    "schema_of_", "try_parse_json", "try_variant_get",
)
COMPLEX_EXTRA = {
    "map", "struct", "named_struct", "element_at", "flatten", "get", "size",
    "cardinality", "slice", "sequence", "arrays_overlap", "arrays_zip",
    "get_json_object", "json_tuple", "parse_json", "variant_get", "typeof",
    "is_variant_null", "is_valid_variant", "str_to_map", "explode",
    "variant_explode", "variant_explode_outer", "inline", "try_element_at",
}

# --- Tier B: scalar and portable, but the semantics live in a dialect —
# date/time formats, time zones, interval arithmetic. Each needs its Spark
# behaviour pinned by a test rather than assumed.
DATETIME_EXTRA = {
    "add_months", "convert_timezone", "curdate", "current_time",
    "current_timezone", "date_diff", "date_from_unix_date", "date_part",
    "date_trunc", "dateadd", "datepart", "day", "dayname", "dayofweek",
    "dayofyear", "extract", "from_unixtime", "from_utc_timestamp", "hour",
    "make_date", "make_dt_interval", "make_interval", "make_time",
    "make_timestamp", "make_timestamp_ltz", "make_timestamp_ntz",
    "make_ym_interval", "minute", "monthname", "months_between", "next_day",
    "quarter", "second", "time_bucket", "time_diff", "time_trunc",
    "to_time", "to_timestamp_ltz", "to_timestamp_ntz", "to_unix_timestamp",
    "to_utc_timestamp", "unix_date", "unix_timestamp", "weekday", "weekofyear",
    "date", "timestamp", "time", "try_to_date", "try_to_time",
    "try_to_timestamp", "try_make_interval", "try_make_timestamp",
    "try_make_timestamp_ltz", "try_make_timestamp_ntz",
}
DATETIME_PREFIX = ("time_from_", "time_to_", "timestamp_", "unix_")

# --- Tier A: a direct Go standard-library equivalent exists. Mechanical.
MATH = {
    "acos", "acosh", "asin", "asinh", "atan", "atan2", "atanh", "cbrt",
    "ceiling", "cos", "cosh", "cot", "csc", "degrees", "e", "exp", "expm1",
    "factorial", "hypot", "ln", "log", "log10", "log1p", "log2", "negative",
    "pi", "pmod", "positive", "pow", "power", "radians", "rint", "sec", "sign",
    "signum", "sin", "sinh", "tan", "tanh", "bround", "isnan", "nanvl",
    "width_bucket",
}
STRING = {
    "ascii", "base64", "bin", "bit_length", "btrim", "char", "char_length",
    "character_length", "chr", "concat_ws", "contains", "decode", "elt",
    "encode", "endswith", "find_in_set", "format_number", "format_string",
    "hex", "instr", "lcase", "left", "len", "levenshtein", "locate", "mask",
    "octet_length", "overlay", "position", "printf", "quote", "repeat",
    "reverse", "right", "sentences", "soundex", "space", "split",
    "split_part", "startswith", "substr", "substring_index", "translate",
    "ucase", "unbase64", "unhex", "url_decode", "url_encode", "luhn_check",
    "is_valid_utf8", "validate_utf8", "make_valid_utf8", "try_url_decode",
    "try_validate_utf8", "to_char", "to_varchar", "parse_url", "try_parse_url",
}
HASHES = {"crc32", "hash", "sha", "sha1", "xxhash64"}
NULLCOND = {
    "if", "ifnull", "isnotnull", "isnull", "nullifzero", "nvl", "nvl2",
    "zeroifnull", "equal_null",
}
BITWISE = {"bit_count", "bit_get", "getbit", "conv"}
REGEXP = {
    "regexp", "regexp_count", "regexp_extract", "regexp_extract_all",
    "regexp_instr", "regexp_like", "regexp_substr", "rlike",
}
CASTS = {
    "bigint", "binary", "boolean", "decimal", "double", "float", "int",
    "smallint", "string", "tinyint", "cast", "to_binary", "to_number",
    "try_to_binary", "try_to_number",
}
TRY_ARITH = {"try_add", "try_divide", "try_mod", "try_multiply", "try_subtract"}


def tier(name):
    if name in go_done:
        return "0-done"
    if name in WINDOW or name in SKETCH_EXTRA or name.startswith(SKETCH_PREFIX):
        return "D-not-scalar"
    if name in RUNTIME or name.startswith(DOMAIN_PREFIX):
        return "E-not-portable"
    if name in COMPLEX_EXTRA or name.startswith(COMPLEX_PREFIX):
        return "C-needs-complex-types"
    if name in DATETIME_EXTRA or name.startswith(DATETIME_PREFIX):
        return "B-datetime-dialect"
    if (name in MATH or name in STRING or name in HASHES or name in NULLCOND
            or name in BITWISE or name in REGEXP or name in CASTS
            or name in TRY_ARITH):
        return "A-mechanical"
    return "?-unclassified"


buckets = {}
for name in fns:
    buckets.setdefault(tier(name), []).append(name)

order = ["0-done", "A-mechanical", "B-datetime-dialect", "C-needs-complex-types",
         "D-not-scalar", "E-not-portable", "?-unclassified"]
total = len(fns)
extra = sorted(go_done - set(fns))
print("Transform registry: %d functions (Spark %s)" % (total, reg["sparkVersion"]))
print("Go registry: %d functions, %d of them outside this catalog\n"
      % (len(go_done), len(extra)))
print("%-24s %5s  %s" % ("TIER", "COUNT", "WHAT IT NEEDS"))
need = {
    "0-done": "already implemented in Go",
    "A-mechanical": "a Go stdlib call + a conformance test",
    "B-datetime-dialect": "Spark's date/format/zone semantics pinned by test",
    "C-needs-complex-types": "a codec (xml/csv/protobuf/xpath) or the variant type",
    "D-not-scalar": "a window/aggregate engine — wrong layer entirely",
    "E-not-portable": "cluster runtime or a domain we do not model",
    "?-unclassified": "manual review",
}
for t in order:
    names = sorted(buckets.get(t, []))
    if not names:
        continue
    print("%-24s %5d  %s" % (t, len(names), need[t]))

print()
for t in order:
    names = sorted(buckets.get(t, []))
    if not names or t == "0-done":
        continue
    print("== %s (%d) ==" % (t, len(names)))
    for i in range(0, len(names), 6):
        print("   " + "  ".join("%-20s" % n for n in names[i:i + 6]))
    print()
