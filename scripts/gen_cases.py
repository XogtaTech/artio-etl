"""Generate conformance cases: one or more inputs per implemented function.

Inputs are chosen to hit the edges that differ between engines rather than the
happy path — a domain error, a negative length, an empty string, a null — since
the happy path is where two implementations are most likely to already agree.
"""
import ast
import json
import sys


def repeated_keys(path):
    """Keys written twice in one dict literal of this file.

    Python keeps the last value of a repeated key without a word, so a second
    "concat": [...] further down a table silently drops every case under the
    first. Four functions lost cases that way before this check existed.
    """
    with open(path, encoding="utf-8") as f:
        tree = ast.parse(f.read(), path)
    found = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Dict):
            continue
        first = {}
        for k in node.keys:
            if not isinstance(k, ast.Constant):
                continue
            if k.value in first:
                found.append((k.value, first[k.value], k.lineno))
            else:
                first[k.value] = k.lineno
    return found

def T(kind, value):
    """An operand Spark must see as a typed value: CAST(value AS kind).

    Spark is strictly typed where a text literal would be coerced here, and a
    double is not writable as a plain JSON number without it becoming a decimal
    on the way in. See typedValue in cmd/conformance.
    """
    return {"cast": kind, "value": value}



# fn -> list of (owner, [args...] [, spark spelling])
CASES = {
    # --- trigonometry: in-domain and out-of-domain -------------------------
    "acos": [(0.5, []), (2, [])], "asin": [(0.5, []), (2, [])],
    "atan": [(1, [])], "acosh": [(2, []), (0.5, [])], "asinh": [(1, [])],
    "atanh": [(0.5, []), (2, [])], "cbrt": [(27, []), (-8, [])],
    "cos": [(0, [])], "cosh": [(1, [])], "sin": [(0, [])], "sinh": [(1, [])],
    "tan": [(0, [])], "tanh": [(1, [])], "exp": [(1, [])], "expm1": [(1, [])],
    "cot": [(1, []), (0, [])], "sec": [(0, [])], "csc": [(1, [])],
    "degrees": [(3.141592653589793, [])], "radians": [(180, [])],
    "rint": [(2.5, []), (3.5, [])],

    # --- logs: null outside the domain --------------------------------------
    "ln": [(1, []), (0, []), (-1, [])],
    "log10": [(100, []), (0, [])],
    "log2": [(8, []), (0, [])],
    "log1p": [(0, []), (-1, [])],
    "log": [(100, [10]), (0, [10])],

    # --- two-argument maths --------------------------------------------------
    "atan2": [(1, [2])], "hypot": [(3, [4])], "pow": [(2, [10])],
    "power": [(2, [10])],
    "pmod": [(-7, [3]), (7, [3])],

    # --- misc maths ----------------------------------------------------------
    "sign": [(-5, []), (0, [])], "signum": [(-5, []), (5, [])],
    "negative": [(5, [])], "positive": [(-5, [])],
    "ceiling": [(2.1, []), (-2.1, [])],
    "factorial": [(5, []), (-1, []), (21, []), (20, [])],
    "bround": [(2.5, []), (3.5, []), (2.567, [2])],
    "round": [(2.5, []), (-17.25, [1])],
    "sqrt": [(9, []), (-1, [])],
    "abs": [(-5, [])], "ceil": [(2.1, [])], "floor": [(2.9, [])],
    "isnan": [(1, [])],
    "nanvl": [(1, [2])],

    # --- null and conditional -------------------------------------------------
    "isnull": [(None, []), ("x", [])],
    "isnotnull": [(None, []), ("x", [])],
    "nvl": [(None, ["fallback"]), ("x", ["fallback"])],
    "ifnull": [(None, ["fallback"]), ("x", ["fallback"])],
    "nvl2": [(None, ["notnull", "isnull"]), ("x", ["notnull", "isnull"])],
    "nullifzero": [(0, []), (5, [])],
    "zeroifnull": [(None, []), (5, [])],
    "equal_null": [(None, [None]), ("a", ["a"]), ("a", ["b"])],
    "coalesce": [(None, ["fb"]), ("x", ["fb"])],
    "nullif": [("EU", ["EU"]), ("US", ["EU"])],
    "greatest": [(99, [100])], "least": [(1250, [100])],

    # --- strings --------------------------------------------------------------
    "ascii": [("A", []), ("", [])],
    "chr": [(65, [])], "char": [(65, [])],
    "base64": [("hello", [])], "unbase64": [("aGVsbG8=", [])],
    "hex": [("abc", []), (255, []), ("AB", [])], "unhex": [("616263", [])],
    "bin": [(5, [])],
    "bit_length": [("abc", [])], "octet_length": [("abc", [])],
    "char_length": [("Éve", [])], "character_length": [("Éve", [])],
    "len": [("Éve", [])], "length": [("Éve Ådams", [])],
    "ucase": [("abc", [])], "lcase": [("ABC", [])],
    "upper": [("abc", [])], "lower": [("ABC", [])],
    "initcap": [("ada lovelace", [])],
    "reverse": [("abc", [])],
    "space": [(3, [])],
    "repeat": [("ab", [3]), ("ab", [-1])],
    "left": [("abc", [2]), ("abc", [-1])],
    "right": [("abc", [2]), ("abc", [-1])],
    "btrim": [("xxabcxx", ["x"])],
    "trim": [("  a  ", [])], "ltrim": [("  a", [])], "rtrim": [("a  ", [])],
    "lpad": [("ab", [5, "."])], "rpad": [("ab", [5, "*"])],
    "concat_ws": [("-", ["a", "b"])],
    "contains": [("hello", ["ell"])],
    "startswith": [("hello", ["he"])], "endswith": [("hello", ["lo"])],
    "instr": [("hello", ["ll"]), ("hello", ["zz"])],
    "substr": [("abcdef", [2, 3])],
    "substring": [("abcdef", [2, 3])],
    "substring_index": [("a.b.c", [".", 2]), ("a.b.c", [".", -2])],
    "split_part": [("a,b,c", [",", 2])],
    "translate": [("abcd", ["abc", "xy"])],
    "find_in_set": [("b", ["a,b,c"]), ("z", ["a,b,c"])],
    "elt": [(2, ["a", "b", "c"])],
    "levenshtein": [("kitten", ["sitting"])],
    "format_number": [(1234567.891, [2])],
    "luhn_check": [("4111111111111111", []), ("4111111111111112", [])],
    "soundex": [("Robert", []), ("Rupert", [])],
    "replace": [("a@example.com", ["@example.com"]), ("US", ["US", "USA"])],
    "regexp_replace": [("ada@x.com", ["^[a-z]+@", "redacted@"])],
    "url_encode": [("a b&c", [])], "url_decode": [("a+b%26c", [])],
    "quote": [("it's", [])],
    "md5": [("abc", [])], "sha2": [("abc", [256]), ("abc", [512])], "crc32": [("abc", [])],

    # --- bitwise and bases -----------------------------------------------------
    "bit_count": [(7, [])],
    "bit_get": [(5, [0]), (5, [1])],
    "getbit": [(5, [0])],
    "conv": [("ff", [16, 10]), ("255", [10, 16])],

    # --- casts ------------------------------------------------------------------
    "bigint": [("42", [])], "int": [("42", [])],
    "double": [("4.5", [])], "string": [(42, [])],
    "boolean": [("true", []), ("false", [])],

    # --- datetime already implemented -------------------------------------------
    "year": [("2026-08-31", [])], "month": [("2026-08-31", [])],
    "dayofmonth": [("2026-08-31", [])],
    "last_day": [("2026-08-01", [])],
    "date_add": [("2026-07-30", [3])], "date_sub": [("2026-08-02", [3])],
    "datediff": [("2026-08-02", ["2026-08-01"])],
    "to_date": [("2026-08-31", [])],

    # --- datetime brought in to complete the Spark surface ----------------------
    # dayofweek is Sunday-first in Spark: 2026-08-24 is a Monday, so 2.
    "quarter": [("2026-08-31", []), ("2026-01-15", [])],
    "dayofweek": [("2026-08-24", []), ("2026-08-28", [])],
    "weekday": [("2026-08-24", []), ("2026-08-28", [])],
    "dayofyear": [("2026-02-01", []), ("2026-12-31", [])],
    "weekofyear": [("2026-01-01", []), ("2026-08-24", [])],
    "hour": [("2026-08-24 13:14:15", []), ("2026-08-24 00:30:00", [])],
    "minute": [("2026-08-24 13:14:15", [])],
    "second": [("2026-08-24 13:14:15", [])],
    "make_date": [(2026, [2, 28]), (2026, [2, 30]), (2024, [2, 29])],
    "add_months": [("2026-01-31", [1]), ("2026-03-31", [-1]), ("2024-01-31", [1])],
    "months_between": [
        ("2026-03-15", ["2026-01-15"]),
        ("2026-03-16 12:00:00", ["2026-01-15"]),
    ],
    "next_day": [("2026-08-24", ["FRIDAY"]), ("2026-08-24", ["Monday"])],
    "from_unixtime": [(86400, []), (0, ["yyyy-MM-dd"])],
    "unix_timestamp": [("1970-01-02 00:00:00", []), ("2026-08-31", [])],
    "unix_seconds": [("2026-01-02 03:04:05", [])],
    "unix_millis": [("2026-01-02 03:04:05", [])],
    "unix_micros": [("2026-01-02 03:04:05", [])],
    "unix_date": [("1970-01-02", []), ("2026-08-31", [])],
    "date_from_unix_date": [(1, []), (19000, [])],
    "timestamp_seconds": [(86400, []), (0, [])],
    "timestamp_millis": [(1000, []), (-1000, [])],
    "timestamp_micros": [(1000000, [])],
    "from_utc_timestamp": [("2026-06-01 12:00:00", ["America/New_York"]),
                           ("2026-01-01 00:30:00", ["Asia/Tokyo"])],
    "to_utc_timestamp": [("2026-06-01 12:00:00", ["America/New_York"]),
                         ("2026-01-01 00:30:00", ["Asia/Tokyo"])],

    # --- regex extraction ---------------------------------------------------------
    # The default index is capture group one, so the patterns group explicitly.
    "regexp_extract": [("order 12345 shipped", ["([0-9]+)"]),
                       ("ab", ["(a)(b)", 2]),
                       ("no digits here", ["([0-9]+)"])],
    "regexp_substr": [("order 12345 shipped", ["([0-9]+)"])],
    "regexp_count": [("a1b22c333", ["[0-9]+"]), ("abc", ["[0-9]+"])],
    "regexp_instr": [("order 12345", ["[0-9]+"]), ("no match", ["[0-9]+"])],

    # --- URLs ----------------------------------------------------------------------
    "parse_url": [
        ("https://user@example.com:8080/path/page?q=hello#frag", ["HOST"]),
        ("https://example.com/path", ["PATH"]),
        ("https://example.com/p?q=hello", ["QUERY"]),
        ("https://example.com/p?q=hello", ["QUERY", "q"]),
        ("https://example.com/p?q=hello", ["QUERY", "zz"]),
        ("https://example.com/p", ["QUERY"]),
        ("https://example.com", ["PATH"]),
        ("https://example.com/p", ["host"]),
        ("not a url", ["HOST"]),
        ("mailto:ada@example.com", ["PATH"]),
        ("https://example.com:8080/x", ["PORT"]),
        ("ftp://example.com/file", ["PROTOCOL"]),
        ("https://example.com/p#frag", ["REF"]),
        ("https://user:pw@example.com", ["USERINFO"]),
        ("https://example.com:8080/p?x=1", ["AUTHORITY"]),
        ("https://example.com/p?x=1", ["FILE"]),
    ],

    # --- conditionals and types -----------------------------------------------------
    "if": [(True, ["yes", "no"]), (False, ["yes", "no"]),
           (5, [1, 2]), (None, [1, 2])],
    "typeof": [(42, []), (4.5, []), (True, []), ("s", [])],

    # --- masking and encodings --------------------------------------------------------
    "mask": [("Ada-42", []), ("a1", ["#", "#", "#"])],
    "encode": [("hello", ["UTF-8"]), ("hello", ["BOGUS"])],
    "decode": [("hello", ["utf-8"]), ("hello", ["BOGUS"])],

    # --- hashes -------------------------------------------------------------------------
    "sha": [("abc", [])], "sha1": [("abc", [])],

    # --- integer arithmetic -----------------------------------------------------------------
    "mod": [(-7, [3]), (7, [3]), (7, [0])],
    "shiftleft": [(1, [3])], "shiftright": [(16, [2])],
    "shiftrightunsigned": [(-1, [60]), (T("bigint", -8), [1])],

    # --- the try_ family: null on the edge instead of an error ------------------------------
    "try_add": [(1, [2]), (9223372036854775807, [1])],
    "try_subtract": [(-9223372036854775808, [1])],
    "try_multiply": [(3, [2])],
    "try_divide": [(1, [4]), (1, [0])],
    "try_to_timestamp": [("2026-08-31", []), ("not a date", [])],

    # --- Spark keyed hashing ------------------------------------------------
    # Strings are the common bucketing/keying case and must be bit-exact.
    # Integer owners are chosen beyond INT range so Spark itself treats them
    # as BIGINT — this engine's ints are always 64-bit, and a Spark INT column
    # hashes as 4 bytes where this engine uses 8 (documented divergence).
    "hash": [("abc", []), ("hello world", [""]),
             ("", []),
             (446744073709551616, []),
             (-9223372036854775807, [])],
    "xxhash64": [("abc", []), ("hello world", [""]),
                 ("", []),
                 (446744073709551616, []),
                 (-9223372036854775807, [])],

    # --- JSON extraction ------------------------------------------------------
    # get_json_object renders scalars bare, missing paths answer null, and
    # $.* over objects is refused here rather than answered empty like Spark.
    "get_json_object": [
        ('{"name":"Acme","open":true}', ["$.name"]),
        ('{"name":"Acme"}', ["$['name']"]),
        ('{"n": 5}', ["$.n"]),
        ('{"flag": true}', ["$.flag"]),
        ('{"a":{"b":{"c":"deep"}}}', ["$.a.b.c"]),
        ('{"list":[1,2,3]}', ["$.list[1]"]),
        ('{"list":[1,2,3]}', ["$.list[*]"]),
        ('{"missing":"no"}', ["$.absent"]),
        ('{"a":null}', ["$.a"]),
        ('{not json', ["$.a"]),
        ('{"x":"y"}', ["$"]),
    ],
    "json_array_length": [
        ('[10,20]', []),
        ('[]', []),
        ('"text"', []),
        ('{"list":[1,2,3]}', []),
    ],
    # from_json is deliberately absent from the sweep: it returns a Row in
    # Spark, so any scalar answer would differ by representation no matter
    # what this engine computes. See docs/PARITY.md.
}


# ---------------------------------------------------------------------------
# The widely used surface, variant by variant.
#
# The first block above is one probe per function. The block below is the
# argument shapes people actually write, and the edges where Spark's answer is
# not the obvious one: a null that is skipped instead of propagated, a start
# position of zero, an ANSI error where a lenient engine would answer null.
# Where Spark's SQL spelling is not f(owner, args...), the third element of a
# case is the Spark spelling, with {0} the owner and {1}, {2} the arguments.
# ---------------------------------------------------------------------------
EXTRA = {
    # --- null handling ----------------------------------------------------
    "coalesce": [(None, [None, "c"]), (None, ["b", "c"]), (7, [None])],
    "nullif": [(5, [5]), (5, [6])],
    "nvl": [(None, [5]), (3, [5])],
    "if": [(True, [None, 2]), (None, [1, None])],

    # --- strings ----------------------------------------------------------
    "concat": [("a", ["b", "c"]), ("a", [None, "c"]), ("", ["x"]),
               (None, ["a"]), ("a", [None])],
    "concat_ws": [("-", ["a", None, "b"]), (",", [None]), (None, ["a"]),
                  ("", ["a", "b"])],
    "substring": [("abcdef", [0, 2]), ("abcdef", [-3, 2]), ("abcdef", [2]),
                  ("abcdef", [2, -1]), ("abcdef", [10, 2]), ("abcdef", [-10, 3]),
                  ("héllo", [2, 3])],
    "substr": [("abcdef", [-2]), ("abcdef", [0])],
    "length": [("", []), ("日本語", [])],
    "char_length": [("日本語", [])],
    "trim": [("  a  ", []), ("\t a \t", []), ("\u00a0a\u00a0", [])],
    "ltrim": [("\t a", []), ("   ", [])],
    "rtrim": [("a \n", [])],
    "btrim": [("abcxxabc", ["abc"]), ("  a  ", [])],
    "upper": [("straße", []), ("éa", [])],
    "lower": [("ÉA", [])],
    "initcap": [("a  b", []), ("hello-world foo_bar", []), ("ÉCOLE élève", [])],
    "replace": [("abc", [""]), ("aaa", ["a", "bb"]), ("abc", ["x", "y"]),
                ("abc", [None, "y"])],
    "regexp_replace": [("a1b22", ["[0-9]+", "#"]), ("ab", ["(a)(b)", "$2$1"]),
                       ("ab", ["(a)", "$1x"]), ("a.b", ["\\.", "-"]),
                       ("abc", ["", "-"]), ("hello", ["l+", ""]),
                       ("a1", ["\\d", "\\$"])],
    "regexp_extract": [("100-200", ["(\\d+)-(\\d+)", 2]),
                       ("100-200", ["(\\d+)-(\\d+)", 0]),
                       ("100-200", ["(\\d+)-(\\d+)", 3]),
                       ("foo", ["bar", 0]),
                       ("a", ["(x)?a", 1])],
    "regexp_extract_all": [("a1b22c333", ["([0-9]+)", 1]),
                           ("a1b22c333", ["[0-9]+", 0]),
                           ("none", ["([0-9]+)", 1])],
    "split": [("a,b,c", [","]), ("a1b22c", ["[0-9]+"]), ("a,b,c", [",", 2]),
              ("abc", [""]), ("a,b,,", [","]), ("a,b,,", [",", -1])],
    "instr": [("héllo", ["l"]), ("hello", [""])],
    "locate": [("hello", ["ll"], "locate({1}, {0})"),
               ("hello", ["l", 4], "locate({1}, {0}, {2})"),
               ("hello", ["l", 0], "locate({1}, {0}, {2})"),
               ("hello", ["", 1], "locate({1}, {0}, {2})")],
    "position": [("hello", ["lo"], "position({1}, {0})")],
    "lpad": [("ab", [5, "xy"]), ("abcdef", [3, "x"]), ("ab", [5]),
             ("ab", [0, "x"]), ("ab", [4, ""])],
    "rpad": [("ab", [5, "xy"]), ("abcdef", [3, "x"]), ("ab", [5])],
    "left": [("abc", [0]), ("héllo", [2])],
    "right": [("héllo", [3])],
    "reverse": [("héllo", []), ("", [])],
    "repeat": [("ab", [0]), ("é", [3])],
    "translate": [("abcabc", ["ab", "x"]), ("abc", ["", "x"])],
    "ascii": [("é", []), ("日", [])],
    "chr": [(321, []), (-1, []), (0, [])],
    "format_string": [("%d items", [5]), ("%s-%s", ["a", "b"]),
                      ("%05.1f", [T("double", 3.14159)]), ("%5s|%-5s|", ["ab", "cd"]),
                      ("%x", [255]), ("100%%", [])],
    "printf": [("%s=%d", ["a", 1])],
    "format_number": [(1234.5, [0]), (-1234567.891, [2]), (0.5, [0]),
                      (1234.5678, [3]), (0, [2]), (12, [-1])],
    "startswith": [(None, ["a"]), ("abc", [None]), ("abc", [""])],
    "endswith": [(None, ["a"]), ("abc", [""])],
    "contains": [("abc", [None]), ("abc", [""])],
    "like": [("abc", ["a%"]), ("abc", ["a_c"]), ("abc", ["b%"]),
             ("a%c", ["a\\%c"]), ("abc", ["A%"]), ("abc", ["a%", None]),
             ("a_c", ["a#_c", "#"])],
    "ilike": [("ABC", ["a%"]), ("abc", ["B%"]), ("abc", ["x%"])],
    "soundex": [("Tymczak", []), ("", []), ("123", []), ("a", []), ("Pfister", [])],
    "levenshtein": [("kitten", ["sitting", 2]), ("kitten", ["sitting", 3]),
                    ("", ["abc"]), ("abc", ["abc"]), ("héllo", ["hello"])],
    "base64": [("héllo", []), ("", [])],
    "unbase64": [("", [])],
    "encode": [("é", ["UTF-8"]), ("é", ["ISO-8859-1"]), ("é", ["US-ASCII"]),
               ("é", ["UTF-16LE"])],
    "decode": [(T("binary", "é"), ["UTF-8"]), (T("binary", "abc"), ["US-ASCII"]),
               (2, [1, "a", 2, "b", "c"]), (3, [1, "a", 2, "b", "c"]),
               (3, [1, "a", 2, "b"]), (None, [None, "n", "x"]),
               ("x", ["x", "hit"])],
    "unhex": [("1", []), ("ZZ", []), ("", [])],
    "hex": [(-1, []), ("é", []), (0, [])],
    "overlay": [("abcdef", ["XY", 2, 3], "overlay({0} placing {1} from {2} for {3})"),
                ("abcdef", ["XY", 2], "overlay({0} placing {1} from {2})")],

    # --- date and time ----------------------------------------------------
    "to_date": [("2026-08-31", ["yyyy-MM-dd"]), ("31/08/2026", ["dd/MM/yyyy"]),
                ("2026-08-31 10:11:12", []), ("not a date", []),
                ("2026-02-30", []), ("2026-8-3", []),
                ("Aug 31, 2026", ["MMM d, yyyy"]), ("20260831", ["yyyyMMdd"]),
                ("31/08/2026", ["yyyy-MM-dd"])],
    "try_to_date": [("not a date", []), ("2026-08-31", []),
                    ("31/08/2026", ["dd/MM/yyyy"]), ("31/08/2026", ["yyyy-MM-dd"])],
    "to_timestamp": [("2026-08-31 10:11:12", []), ("2026-08-31", []),
                     ("2026-08-31T10:11:12", []), ("not a ts", []),
                     ("31/08/2026 10:11", ["dd/MM/yyyy HH:mm"]),
                     ("2026-08-31 10:11:12.345", []),
                     ("2026-08-31 10:11:12", ["yyyy-MM-dd HH:mm:ss"])],
    "try_to_timestamp": [("31/08/2026 10:11", ["dd/MM/yyyy HH:mm"]),
                         ("31/08/2026", ["yyyy-MM-dd"])],
    "date_format": [("2026-08-31 14:05:09", ["yyyy/MM/dd HH:mm"]),
                    ("2026-08-31 14:05:09", ["EEEE, MMM d"]),
                    ("2026-08-31 14:05:09", ["yyyy-MM-dd'T'HH:mm:ss"]),
                    ("2026-08-31 14:05:09.123", ["HH:mm:ss.SSS"]),
                    ("2026-08-31 14:05:09", ["hh:mm a"]),
                    ("2026-08-03", ["d/M/yy"]),
                    ("2026-08-31", ["D"]), ("2026-08-31", ["E"]),
                    ("2026-08-31", ["MMMM"]), ("2026-01-05", ["u"])],
    "date_add": [("2026-01-31", [-1]), ("2026-12-31", [1]), ("2026-02-28", [366])],
    "date_sub": [("2026-03-01", [1]), ("2026-01-01", [-1])],
    "datediff": [("2026-01-01", ["2026-12-31"]), ("2026-08-31 23:59:59", ["2026-08-31 00:00:00"])],
    "date_diff": [("2026-08-31", ["2026-08-01"])],
    "months_between": [("2026-03-31", ["2026-02-28"]),
                       ("2026-03-15", ["2026-01-15", False]),
                       ("2026-03-16", ["2026-01-15", False]),
                       ("2026-03-16 12:00:00", ["2026-01-15", True])],
    "add_months": [("2026-02-28", [12]), ("2026-01-31", [-2])],
    "last_day": [("2024-02-10", []), ("2026-12-01", []),
                 (T("timestamp", "2026-02-10 10:00:00"), [])],
    "next_day": [("2026-08-24", ["Mo"]), ("2026-08-24", ["Mon"]),
                 ("2026-08-24", ["xyz"])],
    "trunc": [("2026-08-31", ["MM"]), ("2026-08-31", ["YEAR"]),
              ("2026-08-31", ["QUARTER"]), ("2026-08-26", ["WEEK"]),
              ("2026-08-31", ["MON"]), ("2026-08-31", ["DAY"]),
              ("2026-08-31", ["yy"])],
    "date_trunc": [("2026-08-31 14:05:09", ["HOUR"], "date_trunc({1}, {0})"),
                   ("2026-08-31 14:05:09", ["month"], "date_trunc({1}, {0})"),
                   ("2026-08-26 14:05:09", ["WEEK"], "date_trunc({1}, {0})"),
                   ("2026-08-31 14:05:09", ["QUARTER"], "date_trunc({1}, {0})"),
                   ("2026-08-31 14:05:09.678", ["SECOND"], "date_trunc({1}, {0})"),
                   ("2026-08-31 14:05:09.678", ["MILLISECOND"], "date_trunc({1}, {0})"),
                   ("2026-08-31 14:05:09", ["bogus"], "date_trunc({1}, {0})"),
                   ("2026-08-31 14:05:09", ["DAY"], "date_trunc({1}, {0})")],
    "date_part": [("2026-08-31", ["year"], "date_part({1}, {0})"),
                  ("2026-08-31 14:05:09", ["hour"], "date_part({1}, {0})"),
                  ("2026-08-31", ["doy"], "date_part({1}, {0})"),
                  ("2026-08-31", ["dow"], "date_part({1}, {0})"),
                  ("2026-08-31", ["dayofweek"], "date_part({1}, {0})"),
                  ("2026-08-31", ["quarter"], "date_part({1}, {0})"),
                  ("2026-08-31", ["week"], "date_part({1}, {0})"),
                  ("2026-08-31", ["bogus"], "date_part({1}, {0})")],
    "extract": [("2026-08-31", ["year"], "extract(YEAR FROM {0})"),
                ("2026-08-31", ["month"], "extract(MONTH FROM {0})"),
                ("2026-08-31 14:05:09", ["second"], "extract(SECOND FROM {0})"),
                ("2026-08-31", ["quarter"], "extract(QUARTER FROM {0})"),
                ("2026-08-31", ["dayofweek"], "extract(DAYOFWEEK FROM {0})"),
                ("2026-08-31", ["doy"], "extract(DOY FROM {0})")],
    "timestampadd": [("2026-01-31 10:00:00", ["DAY", 1], "timestampadd({u1}, {2}, {0})"),
                     ("2026-01-31 10:00:00", ["MONTH", 1], "timestampadd({u1}, {2}, {0})"),
                     ("2026-01-31 10:00:00", ["HOUR", -11], "timestampadd({u1}, {2}, {0})"),
                     ("2026-01-31 10:00:00", ["WEEK", 2], "timestampadd({u1}, {2}, {0})"),
                     ("2026-01-31 10:00:00", ["YEAR", 1], "timestampadd({u1}, {2}, {0})"),
                     ("2026-01-31 10:00:00", ["QUARTER", 1], "timestampadd({u1}, {2}, {0})"),
                     ("2026-01-31 10:00:00", ["MINUTE", 90], "timestampadd({u1}, {2}, {0})"),
                     ("2026-01-31 10:00:00", ["SECOND", 59], "timestampadd({u1}, {2}, {0})"),
                     ("2026-01-31 10:00:00", ["MILLISECOND", 1500], "timestampadd({u1}, {2}, {0})"),
                     ("2026-01-31 10:00:00", ["MICROSECOND", 1], "timestampadd({u1}, {2}, {0})"),
                     ("2024-02-29 10:00:00", ["YEAR", 1], "timestampadd({u1}, {2}, {0})")],
    "timestampdiff": [("2026-01-31 10:00:00", ["DAY", "2026-03-01 09:00:00"], "timestampdiff({u1}, {0}, {2})"),
                      ("2026-01-31 10:00:00", ["MONTH", "2026-02-28 10:00:00"], "timestampdiff({u1}, {0}, {2})"),
                      ("2026-01-31 10:00:00", ["MONTH", "2026-03-31 09:59:59"], "timestampdiff({u1}, {0}, {2})"),
                      ("2026-03-01 10:00:00", ["HOUR", "2026-01-31 10:00:00"], "timestampdiff({u1}, {0}, {2})"),
                      ("2026-01-01 00:00:00", ["YEAR", "2028-12-31 23:59:59"], "timestampdiff({u1}, {0}, {2})"),
                      ("2026-01-01 00:00:00", ["QUARTER", "2026-12-31 23:59:59"], "timestampdiff({u1}, {0}, {2})"),
                      ("2026-01-01 00:00:00", ["WEEK", "2026-01-30 00:00:00"], "timestampdiff({u1}, {0}, {2})"),
                      ("2026-01-01 00:00:00", ["MINUTE", "2026-01-01 01:30:59"], "timestampdiff({u1}, {0}, {2})"),
                      ("2026-01-01 00:00:00", ["SECOND", "2025-12-31 23:59:00"], "timestampdiff({u1}, {0}, {2})"),
                      ("2026-01-01 00:00:00", ["MILLISECOND", "2026-01-01 00:00:01.5"], "timestampdiff({u1}, {0}, {2})")],
    "make_date": [(2026, [13, 1]), (2026, [0, 1]), (2026, [1, 32]), (0, [1, 1])],
    "make_timestamp": [(2026, [8, 31, 10, 11, 12]), (2026, [8, 31, 10, 11, 12.5]),
                       (2026, [8, 31, 10, 11, 60]), (2026, [2, 30, 0, 0, 0]),
                       (2026, [8, 31, 24, 0, 0]),
                       (2026, [8, 31, 10, 11, 12, "America/New_York"])],
    "make_timestamp_ntz": [(2026, [8, 31, 10, 11, 12.25])],
    "make_timestamp_ltz": [(2026, [8, 31, 10, 11, 12])],
    "try_make_timestamp": [(2026, [2, 30, 0, 0, 0]), (2026, [8, 31, 10, 11, 12])],
    "unix_timestamp": [("2026-08-31 10:11:12", []),
                       ("31/08/2026", ["dd/MM/yyyy"]),
                       (T("timestamp", "2026-08-31 10:11:12"), []),
                       (T("date", "2026-08-31"), []),
                       ("garbage", [])],
    "to_unix_timestamp": [("2026-08-31 10:11:12", []),
                          ("2026-08-31", ["yyyy-MM-dd"]),
                          (T("timestamp", "2026-08-31 10:11:12"), [])],
    "from_unixtime": [(1788171072, ["yyyy/MM/dd HH:mm"]), (-1, []), (None, [])],
    "dayofweek": [(T("date", "2026-08-30"), []), ("2026-08-31 23:00:00", [])],
    "day": [("2026-08-31", [])],
    "dayofmonth": [(T("date", "2026-02-28"), [])],
    "year": [(T("timestamp", "2026-12-31 23:59:59"), []), ("0001-01-01", [])],
    "month": [(T("date", "2026-08-31"), [])],
    "hour": [(T("timestamp", "2026-08-31 23:59:59"), [])],
    "weekofyear": [("2026-12-31", []), ("2024-12-30", [])],
    "quarter": [("2026-04-01", []), ("2026-12-31", [])],

    # --- math -------------------------------------------------------------
    "round": [(2.567, [2]), (1234.5678, [-2]), (-2.5, [0]), (15, [-1]),
              (T("double", 2.5), [0]), (T("double", -1.5), [0]),
              (T("double", 2.675), [2]), (0.285, [2]), (125, [-1]),
              (1234567.891, [1]), (99.995, [2]), (T("bigint", 9223372036854775807), [-1]),
              (T("double", 1234.5678), [-2]), (None, [2]), (5, [])],
    "bround": [(2.5, [0]), (-2.5, [0]), (25, [-1]), (35, [-1]), (2.345, [2]),
               (T("double", 2.5), [0]), (T("double", 0.125), [2])],
    "floor": [(-2.5, []), (T("double", -2.5), []), (T("double", 2.9), []),
              (-2.567, [2]), (2.567, [1]), (1234.5, [-2]), (5, [])],
    "ceil": [(-2.5, []), (T("double", -2.5), []), (2.561, [2]), (1234.5, [-2]),
             (5, [])],
    "ceiling": [(2.561, [2])],
    "abs": [(-5.25, []), (T("double", -0.0), []),
            (T("bigint", -9223372036854775808), []), (None, [])],
    "sqrt": [(T("double", 2.0), []), (0, []),
             # decimal operands: a plain decimal literal and a typed decimal
             (2.25, []), (T("decimal(5,2)", "6.25"), [])],
    "pow": [(2, [0.5]), (0, [-1]), (T("double", 2.0), [3]), (-8, [0.333]),
            (T("decimal(5,2)", "2.50"), [2]), (2, [T("decimal(5,2)", "0.50")])],
    "exp": [(0, []), (710, []), (T("decimal(5,2)", "1.50"), [])],
    "ln": [(T("double", 2.718281828459045), []), (T("decimal(5,2)", "2.50"), [])],
    "log": [(2, [8]), (10, [0]), (1, [10]), (-1, [10]),
            (T("decimal(5,1)", "10.0"), [T("decimal(6,1)", "100.0")])],
    "log10": [(1000, []), (-1, []), (T("decimal(6,1)", "1000.0"), [])],
    "cbrt": [(T("decimal(5,1)", "27.0"), [])],
    "log2": [(1024, []), (-1, [])],
    "mod": [(7.5, [2]), (-7.5, [2]), (10.25, [0.5]), (T("double", 7.5), [2]),
            (T("bigint", -7), [3]), (T("bigint", 7), [0]), (7.5, [0]),
            (T("double", 7.5), [0]), (-7, [-3]), (T("bigint", -9223372036854775808), [-1])],
    "try_mod": [(7, [0]), (7, [3]), (7.5, [0])],
    "pmod": [(-7.5, [2]), (7, [0]), (T("bigint", -7), [3]),
             (T("double", -7.5), [2]), (T("double", 7.5), [0]), (7, [-3])],
    "sign": [(T("double", -2.5), []), (-2.5, []), (T("double", 0.0), [])],
    "greatest": [(1, [None, 3]), (1, [2.5]), (T("double", 1.5), [2]),
                 ("a", ["b"]), (T("bigint", 5), [3]), (None, [4])],
    "least": [(1, [None, 3]), ("b", ["a"]), (2, [1.5])],
    "rand": [(None, [42], "rand({1})"), (None, [0], "rand({1})"),
             (None, [-7], "rand({1})")],
    "randn": [(None, [42], "randn({1})")],
    "random": [(None, [42], "random({1})")],
    "width_bucket": [(5.3, [0.2, 10.6, 5]), (-1, [0.2, 10.6, 5]), (11, [0.2, 10.6, 5])],
    "div": [(7, [2], "{0} div {1}"), (-7, [2], "{0} div {1}"), (7, [0], "{0} div {1}")],
    "try_add": [(1, [2]), (T("bigint", 9223372036854775807), [1]),
                (1.5, [2.25]), (T("double", 1.5), [1]), (None, [1]), (1, [None])],
    "try_subtract": [(5, [7]), (1.5, [2.25])],
    "try_multiply": [(T("bigint", 9223372036854775807), [2]), (1.5, [2.25]),
                     (T("double", 1.5), [2])],
    "try_divide": [(1, [4]), (1, [0]), (1.5, [0.5]), (T("double", 1), [3]),
                   (6, [3]), (0, [0])],

    # --- hashing ----------------------------------------------------------
    "md5": [("", []), ("héllo", [])],
    "sha1": [("", [])],
    "sha2": [("abc", [224]), ("abc", [384]), ("abc", [0]), ("abc", [123]),
             ("", [256])],
    "hash": [("abc", [123456789012]), (None, []), ("a", ["b"]), (T("double", 1.5), []),
             (1.5, []), (T("date", "2026-08-31"), []), (T("timestamp", "2026-08-31 10:11:12.5"), []),
             (True, []), (T("double", -0.0), []), ("abcd", []), ("abcdefgh", [])],
    "xxhash64": [("abc", [123456789012]), (None, []), (1.5, []), (T("double", 1.5), []),
                 (T("date", "2026-08-31"), []), (T("timestamp", "2026-08-31 10:11:12.5"), []),
                 (True, []), (T("double", -0.0), []), ("abcd", []), ("abcdefgh", [])],
    "crc32": [("", []), ("héllo", [])],

    # --- types and casts --------------------------------------------------
    "typeof": [(T("date", "2026-08-31"), []), (T("timestamp", "2026-08-31 10:11:12"), []),
               (4.5, []), (T("double", 1.5), []), (None, []), ("2026-08-31", []),
               (T("double", 2.5), []), (True, []), (123456789012, [])],
    "cast": [("42", ["int"], "CAST({0} AS INT)"),
             ("abc", ["int"], "CAST({0} AS INT)"),
             ("42.7", ["int"], "CAST({0} AS INT)"),
             ("2026-08-31", ["date"], "CAST({0} AS DATE)"),
             ("garbage", ["date"], "CAST({0} AS DATE)"),
             ("true", ["boolean"], "CAST({0} AS BOOLEAN)"),
             ("maybe", ["boolean"], "CAST({0} AS BOOLEAN)"),
             (T("double", 1.5), ["string"], "CAST({0} AS STRING)"),
             (T("double", 2.9), ["bigint"], "CAST({0} AS BIGINT)"),
             (T("double", -2.9), ["bigint"], "CAST({0} AS BIGINT)"),
             ("99999999999", ["int"], "CAST({0} AS INT)"),
             (" 42 ", ["int"], "CAST({0} AS INT)"),
             ("4.5", ["double"], "CAST({0} AS DOUBLE)"),
             ("2026-08-31 10:11:12", ["timestamp"], "CAST({0} AS TIMESTAMP)"),
             (None, ["int"], "CAST({0} AS INT)"),
             (12345, ["string"], "CAST({0} AS STRING)"),
             (True, ["string"], "CAST({0} AS STRING)")],
    "try_cast": [("abc", ["int"], "TRY_CAST({0} AS INT)"),
                 ("42", ["int"], "TRY_CAST({0} AS INT)"),
                 ("garbage", ["date"], "TRY_CAST({0} AS DATE)"),
                 ("99999999999", ["int"], "TRY_CAST({0} AS INT)"),
                 ("maybe", ["boolean"], "TRY_CAST({0} AS BOOLEAN)")],
    # --- the long tail of the string family ---------------------------------
    "substring_index": [("a.b.c", [".", 0]), ("a.b.c", [".", 5]), ("a.b.c", [".", -5]),
                        ("a..b", [".", 2]), ("abc", ["", 1]), ("héllo wörld", ["ö", 1])],
    "split_part": [("a,b,c", [",", 0]), ("a,b,c", [",", 5]), ("a,b,c", [",", -1]),
                   ("", [",", 1]), ("abc", ["", 1])],
    "elt": [(1, ["a", "b"]), (0, ["a", "b"]), (3, ["a", "b"]), (2, ["a", None])],
    "find_in_set": [("b", ["a,b,c"]), ("b,c", ["a,b,c"]), ("", ["a,,c"]), ("b", [""])],
    "mask": [("AbCd-1234", []), ("AbCd-1234", ["*", "_", "9"]), ("é1", [])],
    "luhn_check": [("", []), ("4111-1111", [])],
    "octet_length": [("héllo", []), ("日本", [])],
    "bit_length": [("é", [])],
    "bin": [(-1, []), (0, []), (10, [])],
    "conv": [("-ff", [16, 10]), ("zz", [36, 10]), ("", [10, 2]), ("12", [3, 10]),
             ("100", [2, 16]), ("ff", [16, -10])],
    "url_encode": [("é ü", []), ("a/b?c=d", [])],
    "url_decode": [("a%20b", []), ("%zz", [])],
    "quote": [("a'b\\c", [])],
    "space": [(0, []), (-1, [])],
    "dayname": [("2026-08-31", []), (T("timestamp", "2026-09-06 10:00:00"), [])],
    "monthname": [("2026-08-31", [])],

    # --- named conversions ---------------------------------------------------
    "bigint": [(" 42 ", []), ("4.5", []), ("9223372036854775808", []),
               (T("double", 3.99), []), (T("double", -3.99), []), (True, [])],
    "int": [("abc", []), (T("double", 3.5), []), (T("double", 1e20), []), ("2147483648", [])],
    "smallint": [("40000", []), ("-7", [])],
    "tinyint": [("200", []), ("100", [])],
    "double": [("1e3", []), (" 2.5 ", []), ("abc", []), ("NaN", []), ("-Infinity", []),
               ("1.5d", []), (5, []), (1.25, [])],
    "decimal": [("1.555", []), (12345, []), (T("double", 2.5), []), ("abc", []), ("1e2", [])],
    "string": [(T("double", 1e10), []), (T("double", 1.0E-5), []), (T("double", 100.0), []),
               (T("double", 123456789.0), []), (T("double", 0.001), []), (1.50, []),
               (T("timestamp", "2026-08-31 10:11:12.5"), []), (T("date", "2026-08-31"), []),
               (False, [])],
    "boolean": [("T", []), ("yes", []), ("0", []), ("  false ", []), ("", []),
                (0, []), (2, []), (T("double", 0.0), [])],
    "date": [("2026-8-3", []), ("2026-08-31 23:59:59", []), ("2026", []), ("2026-08", []),
             ("  2026-08-31  ", []), ("2026-08-31T10:11:12Z", []), ("20260831", []),
             ("2026-13-01", []), ("2026-08-31x", []),
             (T("timestamp", "2026-08-31 23:59:59"), [])],
    "timestamp": [("2026-08-31", []), ("2026-08-31 10:11", []), ("2026-08-31T10:11:12.123456789", []),
                  ("2026-08-31 10:11:12+02:00", []), ("2026-08-31 10:11:12 UTC", []),
                  ("2026-08-31 10:11:12Z", []), ("2026-08-31 25:00:00", []),
                  (T("date", "2026-08-31"), []), (1788171072, []),
                  (T("double", 1788171072.5), []), ("2026-08-31 10:11:12.5", [])],

    # --- to_char / to_varchar: the number format model --------------------
    # Edge-first: an invalid format, a null on either side, a negative, a value
    # that does not fit its slots, and zero (which prints blank, not "0", under
    # a leading 9). The format is the second argument; the value is the owner.
    "to_char": [
        (12, [""]), (12, ["abc"]), (12, ["X"]), (12, ["99.99.9"]), (12, ["$$99"]),
        (12, ["9,,9"]), (12, [",99"]), (12, ["99,"]), (12, ["9.9,9"]), (12, ["9$9"]),
        (12, ["99$"]), (12, ["S99S"]), (12, ["MI99MI"]), (12, ["99PRS"]), (12, ["PR99"]),
        (12, ["99 "]), (12, ["$"]), (12, ["S"]), (12, ["$S99"]), (12, ["9.9$"]),
        (12, ["9PR9"]), (12, ["9S9"]), (12, ["9,.9"]), (12, ["G99"]),
        (None, ["99"]), (12, [None]), (None, [None]), (None, ["abc"]),
        (-1234, ["9999"]), (-1234, ["S9999"]), (1234, ["S9999"]), (1234, ["9999S"]),
        (-1234, ["9999S"]), (-1234, ["9999MI"]), (1234, ["9999MI"]), (-1234, ["9999PR"]),
        (1234, ["9999PR"]), (-1234, ["MI9999"]), (-1234, ["S$9999"]), (-1234, ["$9999S"]),
        (12345, ["999"]), (-12345, ["999"]), (454, ["9"]), (1234, ["9,99"]),
        (123.456, ["999.9"]), (123.456, ["999.99"]), (0.05, ["9.9"]), (99.95, ["99.9"]),
        (0.5, ["9"]), (-1.5, ["9"]), (12345, ["S$9,99"]), (-12345, ["9,99PR"]),
        (454, ["999"]), (454, ["9999"]), (454, ["0000"]), (454, ["0999"]),
        (454.5, ["999.99"]), (454.5, ["999D99"]), (454, ["999."]), (454, [".999"]),
        (1234567, ["9,999,999"]), (1234567, ["9G999G999"]), (12, ["9,999"]), (12, ["0,000"]),
        (1234, ["$9,999"]), (1234, ["9,999$"]), (1234, ["$9999"]),
        (0, ["9"]), (0, ["0"]), (0, ["99"]), (0, ["90"]), (0, ["09"]), (0, ["9.9"]),
        (0, ["0.0"]), (0, [".9"]), (0, ["S99"]), (0, ["99S"]), (0, ["MI99"]), (0, ["9PR"]),
        (0, ["9,9,0,9"]), (0, ["9,9,9,9"]), (0, ["$0,099.9"]), (0, ["$99"]), (0, ["$09"]),
        (0, ["9."]), (0, ["99."]), (0, ["S99."]), (0, ["99.S"]), (0, ["9.S"]),
        (0.5, [".9"]), (0.5, ["9.9"]), (0.5, ["99.9"]), (0.5, ["09.9"]), (0.5, ["S9.9"]),
        (-0.5, ["9.9PR"]), (-0.5, ["99.9PR"]), (-0.5, ["9.9MI"]), (-0.5, ["S$99.9"]),
        (0.5, ["$99.9"]), (0.5, ["$.9"]), (-5, ["$.9PR"]),
        (-5, ["$9.PR"]), (-5, ["$99.9PR"]), (5, ["S99"]), (-5, ["S99"]), (5, ["MI$99"]),
        (-5, ["S$99"]), (5, ["99.9S"]), (5, ["9PR"]), (5, ["S9PR"]), (-12, ["S99PR"]),
        (12, ["S99MI"]), (-12, ["MI99S"]), (12, ["s99"]), (12, ["99mi"]), (12, ["99d9"]),
        (12, ["9g9"]), (12, ["99.9"]), (1000.5, ["9,999.9"]), (1000.5, ["09,999.99"]),
        (5, ["9,9,9,9"]), (5, ["0,9,9,9"]), (5, ["9,0,9,9"]), (12345, ["00,000"]),
        (9223372036854775807, ["9999999999999999999"]),
        (-9223372036854775808, ["9999999999999999999"]),
        (T("double", 1234.5), ["9999.9"]), (T("double", -0.1), ["9.99"]),
        (T("double", 0.0), ["9.9"]), (T("double", 1e20), ["9"]),
        (T("double", 1e15), ["9999999999999999"]), (T("double", 1e-5), ["9.99999"]),
        (T("double", 1.23456789012345678), ["9.999999999999999999"]),
        (T("double", "NaN"), ["9"]), (T("double", "Infinity"), ["9"]),
        (T("double", 0.1), ["9.9999999999999999999"]),
        ("12", ["99"]), ("abc", ["99"]), ("12.5", ["99"]), ("12.5", ["99.9"]),
        ("1e3", ["9999"]), ("  12 ", ["99"]), ("", ["99"]), ("-12", ["S99"]),
        (T("date", "2026-01-02"), ["yyyy-MM-dd"]),
        (T("timestamp", "2026-01-02 03:04:05"), ["yyyy-MM-dd HH:mm:ss"]),
        (T("timestamp", "2026-01-02 03:04:05"), ["yyyy"]),
        (T("date", "2026-01-02"), [None]), (T("date", "2026-01-02"), ["bogus"]),
        (T("date", "2026-01-02"), ["EEEE"]),
        (True, ["99"]),
    ],
    "to_varchar": [
        (12, ["99"]), (-12, ["S99"]), (12, ["abc"]), (None, ["99"]), (12, [None]),
        (T("date", "2026-01-02"), ["yyyy"]), (454.5, ["999.99"]), (0, ["9"]),
    ],

    # --- to_number / try_to_number: parse by the same model ----------------
    # The result is a DECIMAL as wide as the format: 999.99 is decimal(5,2).
    "to_number": [
        ("454", ["999"]), ("454", ["9"]), ("454", ["99"]), ("45", ["999"]),
        ("0454", ["999"]), ("0454", ["9999"]), ("0454", ["0999"]), ("454", ["0999"]),
        ("54", ["0999"]), (" 454", ["999"]), ("454 ", ["999"]), ("4 54", ["999"]),
        ("4 5 4 5", ["999"]), ("454.5", ["999.9"]), ("454.50", ["999.9"]),
        ("454.5", ["999.99"]), ("454", ["999.99"]), ("454.", ["999.99"]), ("454.", ["999."]),
        (".5", [".9"]), (".5", ["9.9"]), ("0.5", [".9"]), ("0.5", ["9.9"]), ("0.5", ["0.9"]),
        (".5", ["0.9"]), ("0", [".9"]), ("00", [".99"]), (" .5", [".9"]), (". 5", [".9"]),
        ("1,234", ["9,999"]), ("1,234,567", ["9,999,999"]), ("1234", ["9,999"]),
        ("1,234", ["9999"]), ("1,234", ["9G999"]), ("1.234", ["9G999"]), ("1,23", ["9,999"]),
        ("12,345", ["9,999"]), ("1,4", ["9,99"]), ("454", ["9,99"]), ("1,4,5", ["9,9,9"]),
        ("145", ["9,9,9"]), ("0,12", ["9,999"]), (",12", ["9,999"]), ("1,", ["9,99"]),
        ("1,234", ["09,999"]), ("01,234", ["09,999"]), ("0,05", ["0,99"]), ("5", ["0,99"]),
        ("$454", ["$999"]), ("454", ["$999"]), ("$ 454", ["$999"]), ("$454", ["999"]),
        (" $454", ["$999"]),
        ("-454", ["999"]), ("-454", ["S999"]), ("+454", ["S999"]), ("454", ["S999"]),
        ("454-", ["999S"]), ("454+", ["999S"]), ("454-", ["999MI"]), ("454+", ["999MI"]),
        ("-454", ["MI999"]), ("+454", ["MI999"]), ("<454>", ["999PR"]), ("454", ["999PR"]),
        ("<454", ["999PR"]), ("454>", ["999PR"]), ("-454", ["999PR"]), ("<454> ", ["999PR"]),
        ("-$454", ["S$999"]), ("$-454", ["S$999"]), ("$454-", ["$999MI"]),
        ("<$454>", ["$999PR"]), ("-4-", ["S9MI"]), ("+4-", ["S9MI"]), ("<-4>", ["S9PR"]),
        ("abc", ["999"]), ("", ["999"]), ("   ", ["999"]), ("-", ["S9"]), (".", ["9.9"]),
        (None, ["999"]), ("454", [None]), ("454", [""]), ("454", ["abc"]),
        ("454", ["99.99.9"]), ("454", ["99,"]), ("454", ["$$9"]),
        ("1e3", ["9999"]), ("0", ["9"]), ("00", ["99"]), ("0.0", ["9.9"]), ("0.00", ["9.9"]),
        ("-0", ["S9"]), ("005", ["909"]), ("5", ["909"]), ("5", ["09"]), ("05", ["09"]),
        ("1.5", ["99.90"]), ("1.50", ["99.90"]), ("1.5", ["99.09"]), ("1.", ["99.9"]),
        ("1", ["99.9"]), ("1.2.3", ["99.9"]),
        ("12", ["9d9"]), ("1.2", ["9d9"]), ("1,2", ["9g9"]), ("12-", ["99s"]), ("<12>", ["99pr"]),
        ("１２", ["99"]), ("٣٤", ["99"]),
        (454, ["999"]), (-454, ["S999"]), (454.5, ["999.9"]), (T("double", 454.0), ["999.9"]),
        (T("double", 454.0), ["999"]), (True, ["9"]), (1, ["99.99"]),
        ("999999999999999999", ["999999999999999999"]),
    ],
    "try_to_number": [
        ("454", ["999"]), ("abc", ["999"]), ("454", ["99"]), ("0454", ["999"]),
        ("<454>", ["999PR"]), ("454", ["abc"]), ("454", [""]), (None, ["999"]),
        ("454", [None]), ("1,234.5", ["9,999.9"]), ("1,234.56", ["9,999.9"]), ("0.5", ["9"]),
        (454, ["999"]), ("", ["9"]),
    ],

    # --- randstr(length, seed): Spark's seeded random string ---------------
    # The generator is Spark's, so a (length, seed) is the string Spark gives
    # the first row of the first partition. The seedless form is refused here
    # on purpose (see DESIGN_REFUSALS).
    "randstr": [
        (10, [42]), (10, [0]), (10, [-7]), (0, [42]), (1, [42]), (62, [1]),
        (100, [123456789]), (16, [9223372036854775807]), (16, [-9223372036854775808]),
        (-1, [42]), (None, [42]), (10, [None]), ("10", [42]), (T("bigint", 10), [42]),
        (10, [42.5]), (10, ["42"]), (2147483648, [42]), (5, [2147483647]), (5, [-2147483648]),
        (3, [100]), (3, [101]),
    ],

}
for _fn, _variants in EXTRA.items():
    CASES.setdefault(_fn, []).extend(_variants)

# These four names already have two-argument cases in EXTRA, so the
# three-argument forms are merged in separately rather than as repeated keys.
THREE_ARG = {
    # --- the three-argument date_add/dateadd and datediff/date_diff -------
    # Spark's TimestampAdd and TimestampDiff, which take the unit as a bare
    # keyword first. All four names are accepted by Spark in this form. The unit
    # is spelled {u1} so the oracle sees the keyword, not a string.
    "dateadd": [
        ("2026-01-31 10:00:00", ["YEAR", 1], "dateadd({u1}, {2}, {0})"),
        ("2024-02-29 10:00:00", ["YEAR", 1], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["QUARTER", 1], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["MONTH", 1], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["MONTH", -13], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["WEEK", 2], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["DAY", 1], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["DAY", -31], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["DAYOFYEAR", 1], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["HOUR", -11], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["MINUTE", 90], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["SECOND", 59], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["MILLISECOND", 1500], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["MICROSECOND", 1], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00.000001", ["MICROSECOND", 1], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["day", 1], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["DAYS", 1], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["YEARS", 1], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["FORTNIGHT", 1], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["DAY", 2147483648], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["DAY", 1.5], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["SECOND", 1.5], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["YEAR", 100000], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["YEAR", -3000], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["HOUR", 3000000], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["MICROSECOND", 9223372036854775807], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["DAY", None], "dateadd({u1}, {2}, {0})"),
        (None, ["DAY", 1], "dateadd({u1}, {2}, {0})"),
        ("abc", ["DAY", 1], "dateadd({u1}, {2}, {0})"),
        (T("date", "2026-01-31"), ["DAY", 1], "dateadd({u1}, {2}, {0})"),
        (T("date", "2026-01-31"), ["HOUR", 1], "dateadd({u1}, {2}, {0})"),
        ("2026-01-31", ["WEEK", 1], "dateadd({u1}, {2}, {0})"),
        (T("timestamp", "9999-12-31 23:59:59"), ["SECOND", 1], "dateadd({u1}, {2}, {0})"),
        (T("timestamp", "0001-01-01 00:00:00"), ["SECOND", -1], "dateadd({u1}, {2}, {0})"),
        # the two-argument form is unchanged
        ("2026-01-31", [1]), ("2026-01-31", [-1]), ("2026-01-31", [None]),
    ],
    "date_add": [
        ("2026-01-31 10:00:00", ["MONTH", 1], "date_add({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["DAY", -1], "date_add({u1}, {2}, {0})"),
        ("2026-01-31 10:00:00", ["HOUR", 36], "date_add({u1}, {2}, {0})"),
        (T("date", "2026-01-31"), ["QUARTER", 1], "date_add({u1}, {2}, {0})"),
        (None, ["DAY", 1], "date_add({u1}, {2}, {0})"),
        ("2026-01-31", [1.5]), ("2026-01-31", [2147483647]),
        ("9999-12-31", [1]),
    ],
    "date_sub": [
        ("2026-01-31", ["MONTH", 1], "date_sub({u1}, {2}, {0})"),
        ("2026-01-31", [1, 2]),
    ],
    "datediff": [
        ("2026-01-31 10:00:00", ["DAY", "2026-03-01 09:00:00"], "datediff({u1}, {0}, {2})"),
        ("2026-01-31 10:00:00", ["MONTH", "2026-02-28 10:00:00"], "datediff({u1}, {0}, {2})"),
        ("2026-01-31 10:00:00", ["MONTH", "2026-03-31 09:59:59"], "datediff({u1}, {0}, {2})"),
        ("2026-03-01 10:00:00", ["HOUR", "2026-01-31 10:00:00"], "datediff({u1}, {0}, {2})"),
        ("2026-01-01 00:00:00", ["YEAR", "2028-12-31 23:59:59"], "datediff({u1}, {0}, {2})"),
        ("2026-03-01 10:00:00", ["YEAR", "2024-03-01 10:00:01"], "datediff({u1}, {0}, {2})"),
        ("2026-01-01 00:00:00", ["QUARTER", "2026-12-31 23:59:59"], "datediff({u1}, {0}, {2})"),
        ("2026-01-01 00:00:00", ["WEEK", "2026-01-30 00:00:00"], "datediff({u1}, {0}, {2})"),
        ("2026-01-01 00:00:00", ["MINUTE", "2026-01-01 01:30:59"], "datediff({u1}, {0}, {2})"),
        ("2026-01-01 00:00:00", ["SECOND", "2025-12-31 23:59:00"], "datediff({u1}, {0}, {2})"),
        ("2026-01-01 00:00:00", ["MILLISECOND", "2026-01-01 00:00:01.5"], "datediff({u1}, {0}, {2})"),
        ("2026-03-01 10:00:00", ["MICROSECOND", "2026-03-01 10:00:00.5"], "datediff({u1}, {0}, {2})"),
        ("2026-03-01 10:00:00.9", ["MILLISECOND", "2026-03-01 10:00:00"], "datediff({u1}, {0}, {2})"),
        ("2026-03-01 10:00:00", ["DAYOFYEAR", "2026-03-05 10:00:00"], "datediff({u1}, {0}, {2})"),
        ("2026-03-01 10:00:00", ["DAYS", "2026-03-05 10:00:00"], "datediff({u1}, {0}, {2})"),
        ("2026-03-01 10:00:00", ["day", "2026-03-05 10:00:00"], "datediff({u1}, {0}, {2})"),
        ("2026-03-01 10:00:00", ["DAY", "2026-03-05"], "datediff({u1}, {0}, {2})"),
        (T("date", "2026-03-01"), ["DAY", T("date", "2026-03-05")], "datediff({u1}, {0}, {2})"),
        (T("timestamp", "2026-01-31 00:00:00"), ["MONTH", T("date", "2026-03-01")], "datediff({u1}, {0}, {2})"),
        (T("timestamp", "0001-01-01 00:00:00"), ["MICROSECOND", T("timestamp", "9999-12-31 23:59:59")], "datediff({u1}, {0}, {2})"),
        (T("timestamp", "0001-01-01 00:00:00"), ["SECOND", T("timestamp", "9999-12-31 23:59:59")], "datediff({u1}, {0}, {2})"),
        (None, ["DAY", "2026-03-05 10:00:00"], "datediff({u1}, {0}, {2})"),
        ("2026-03-05 10:00:00", ["DAY", None], "datediff({u1}, {0}, {2})"),
        ("abc", ["DAY", "2026-03-05 10:00:00"], "datediff({u1}, {0}, {2})"),
        ("2026-03-05", ["FORTNIGHT", "2026-03-06"], "datediff({u1}, {0}, {2})"),
        # the two-argument form is unchanged
        (T("date", "2026-03-05"), ["2026-03-01"]), (T("date", "2026-03-05"), [None]),
        ("2026-03-05 23:59:59", ["2026-03-01"]),
    ],
    "date_diff": [
        ("2026-03-01 10:00:00", ["MONTH", "2026-05-31 10:00:00"], "date_diff({u1}, {0}, {2})"),
        ("2026-03-01 10:00:00", ["DAY", "2026-02-01 10:00:00"], "date_diff({u1}, {0}, {2})"),
        ("2026-03-01 10:00:00", ["HOUR", "2026-03-01 09:00:00"], "date_diff({u1}, {0}, {2})"),
        (T("date", "2026-03-01"), ["DAY", T("date", "2026-03-05")], "date_diff({u1}, {0}, {2})"),
        (None, ["DAY", "2026-03-05 10:00:00"], "date_diff({u1}, {0}, {2})"),
        (T("date", "2026-03-05"), ["2026-03-01"]),
    ],
}
for _fn, _variants in THREE_ARG.items():
    CASES.setdefault(_fn, []).extend(_variants)


# ---------------------------------------------------------------------------
# Nested types: constructors, array and map functions, higher-order functions,
# JSON and CSV, binary.
#
# Operands are objects the harness (cmd/conformance) builds on both sides:
# A(...) an array, M([k, v], ...) a map, S(["name", v], ...) a struct, N(type) a
# typed null. Spark's lambda forms are spelled in the optional third element,
# with {0} the owner and {1}, {2} the declared arguments; the engine side runs
# the same case through its named-function form.
# ---------------------------------------------------------------------------
def A(*elems):
    return {"array": list(elems)}


def M(*pairs):
    return {"map": [list(p) for p in pairs]}


def S(*pairs):
    return {"struct": [list(p) for p in pairs]}


def N(t):
    return {"null": t}


def STR_NULL():
    return T("string", None)


def jt(n):
    cols = ", ".join("'c%d', c%d" % (i, i) for i in range(n))
    args = ", ".join("{%d}" % (i + 1) for i in range(n))
    return "(select named_struct(%s) from (select json_tuple({0}, %s)))" % (cols, args)  # nosec B608 -- benchmark or CI script over its own generated tables


NESTED = {
    # --- constructors --------------------------------------------------------
    "struct": [
        (1, ["a"]), (1, [None]), (None, []), (1, [A(1, 2), M(["a", 1])]),
        (T("double", "1.5"), [True, T("date", "2026-01-02")]),
        (A(1, None), [A()]),
        # bare column references name their fields; anything else is positional
        (1, [], "(select struct(a) from (select {0} as a))", {"owner": "a"}),
        (1, [2, "x"], "(select struct(a, 2, b) from (select {0} as a, {2} as b))", {"owner": "a", "args": ["", "b"]}),
        (1, [1], "(select struct(a, a) from (select {0} as a))", {"owner": "a", "args": ["a"]}),
        (1, [5], "(select struct({0}, c) from (select {1} as c))", {"args": ["c"]}),
        (1, ["x"], "(select struct(c, d) from (select {0} as c, {1} as d))", {"owner": "c", "args": ["d"]}),
    ],
    "named_struct": [
        (1, ["a"], "named_struct({1}, {0})"),
        (1, ["a", "b", "x"], "named_struct({1}, {0}, {2}, {3})"),
        (1, ["a", "a", 2], "named_struct({1}, {0}, {2}, {3})"),
        (None, ["a", "b", None], "named_struct({1}, {0}, {2}, {3})"),
        (A(1), ["a", "b", M(["k", 2])], "named_struct({1}, {0}, {2}, {3})"),
        (1, ["a", "b", T("decimal(5,2)", "1.50")], "named_struct({1}, {0}, {2}, {3})"),
        (1, [None], "named_struct({1}, {0})"),
        (1, [5], "named_struct({1}, {0})"),
        (1, ["a", "b"], "named_struct({1}, {0}, {2})"),
    ],
    "map": [
        (1, ["a", 2, "b"]), (1, ["a"]), (1, ["a", 1, "b"]), (None, ["a"]),
        (1, ["a", "x", "b"]), (1, [2, 3, 4.5]), (1, [2, 3, T("double", "4")]),
        (1.5, ["a", 2, "b"]), (1, [A(1), 2, A(2, 3)]), (1, [None, 2, 3]),
        (1, [A(1), 2, A("x")]), ("a", [1, "b", 2]), (T("date", "2026-01-02"), ["x"]),
        (1, ["a", 2, None]), 
    ],
    "map_from_arrays": [
        (A(1, 2), [A("a", "b")]), (A(1, 2), [A("a")]), (A(1, 1), [A("a", "b")]),
        (A(1, None), [A("a", "b")]), (N("array<int>"), [A("a")]),
        (A(1), [N("array<string>")]), (A(), [A()]), (1, [A(1)]), (A(1), ["a"]),
        (A("a", "b"), [A(A(1), A(2, 3))]), (A(1, 2), [A(None, None)]),
    ],
    "arrays_zip": [
        (A(1, 2), [A("x")], "(select arrays_zip(a, b) from (select {0} as a, {1} as b))", {"owner": "a", "args": ["b"]}),
        (A(1, 2), [A(1)], "(select arrays_zip(a, array(1)) from (select {0} as a))", {"owner": "a"}),
        (A(1, 2), [A(1, 2)], "(select arrays_zip(a, a) from (select {0} as a))", {"owner": "a", "args": ["a"]}),
        (A(1, 2), [A(3)], "(select arrays_zip(array(1,2), b) from (select {1} as b))", {"args": ["b"]}),
        (A(1, 2), [N("array<int>")], "(select arrays_zip(a, b) from (select {0} as a, {1} as b))", {"owner": "a", "args": ["b"]}),
        (A(1, 2), [A("a", "b")]), (A(1, 2, 3), [A("a")]), (A(1), []),
        (A(1, 2), [A("a", "b"), A(True, False)]), (A(1, None), [A("a", None)]),
        (A(), [A(1)]), (A(), [A()]), (A(1, 2), [N("array<int>")]),
        (N("array<int>"), [A(1)]), (1, [A(1)]), (A(1), ["a"]),
        (A(1, 2), [A(A(1), A(2))]), (A(1), [A(1), A(2), A(3), A(4), A(5), A(6)]),
        (A(T("decimal(5,2)", "1.50")), [A(T("date", "2026-01-02"))]),
    ],
    # --- array mutators and queries -------------------------------------------
    "array_append": [
        (A(1, 2), [3]), (A(1, 2), [None]), (A(1, 2), ["a"]), (A("a"), [1]),
        (A(), [1]), (A(1, 2), [1.5]), (A(1.5), [1]), (A(1), [T("double", "1.5")]),
        (A(T("double", "1.5")), [1]), (A(None), [1]), (A(None), ["a"]),
        (A(A(1)), [A(2)]), (A(A(1)), [A("a")]), (A(M(["a", 1])), [M(["b", 2])]),
        (1, [1]), (M(["a", 1]), [1]), (N("array<int>"), [1]),
        (A(T("date", "2026-01-01")), [T("timestamp", "2026-01-01 10:00:00")]),
        (A(1, 2), [T("bigint", "3")]),
    ],
    "array_prepend": [
        (A(1, 2), [3]), (A(1, 2), [None]), (A("a"), [1]), (A(), ["x"]),
        (A(1), [T("double", "1.5")]), (A(A(1)), [A(2, 3)]), (1, [1]),
        (N("array<int>"), [1]),
    ],
    "array_insert": [
        (A(1, 2, 3), [2, 9]), (A(1, 2, 3), [-1, 9]), (A(1, 2, 3), [-2, 9]),
        (A(1, 2, 3), [4, 9]), (A(1, 2, 3), [6, 9]), (A(1, 2, 3), [0, 9]),
        (A(1, 2, 3), [-4, 9]), (A(1, 2, 3), [-5, 9]), (A(1, 2, 3), [-3, 9]),
        (A(1, 2, 3), [1, 9]), (A(1, 2, 3), [2, None]), (A(1, 2, 3), [N("int"), 9]),
        (A(), [1, 9]), (A(), [-1, 9]), (A(1, 2, 3), [2.0, 9]), (A(1, 2, 3), ["2", 9]),
        (A(1, 2, 3), [2147483647, 9]), (A(1, 2, 3), [-2147483648, 9]),
        (A(1, 2, 3), [3000000000, 9]), (A(1, 2, 3), [2, "x"]), (A(1, 2, 3), [3, 9]),
        (A("a", "b"), [3, "c"]), (A(None, 1), [2, 5]), (N("array<int>"), [1, 9]),
        (1, [1, 9]), (A(1, 2), [2, T("double", "1.5")]), (A(A(1)), [1, A(2)]),
        (A(1, 2, 3), [10, 9]), (A(1, 2, 3), [-10, 9]),
    ],
    "array_compact": [
        (A(1, None, 2, None), []), (N("array<int>"), []), (A(), []), (A(None), []),
        (A(1, 2), []), (A(A(1), None), []), (A("a", None, "b"), []), (1, []),
        (A(T("decimal(5,2)", "1.50"), None), []),
    ],
    "array_size": [
        (A(1, 2), []), (N("array<int>"), []), (A(), []), (A(None, None), []),
        (M(["a", 1]), []), ("abc", []), (A(A(1), A(2, 3)), []),
    ],
    "arrays_overlap": [
        (A(1, 2), [A(2, 3)]), (A(1, 2), [A(3)]), (A(1, None), [A(3)]),
        (A(1, None), [A(1)]), (A(None), [A(None)]), (A(), [A(None)]),
        (A(), [A(1)]), (A(1), [A()]), (N("array<int>"), [A(1)]), (A(1), [N("array<int>")]),
        (A(1, 2), [A("a")]), (A(1, 2), [A("1")]), (A(1, 2), [A(2.0)]),
        (A(1), [A(T("bigint", "1"))]), (A(1), [A(T("double", "1"))]),
        (A(1.5), [A(1.5)]), (A(1.5), [A(1.55)]), (A(1, 2), [A(3, None)]),
        (A(None, 1), [A(None, 2)]), (A(1), [A(None, 2)]), (A(1, 2), [A(None, 2)]),
        (A(A(1)), [A(A(1))]), (A("a", "b"), [A("b")]), (A(1, 2), [A()]),
        (A(None, None), [A()]), (1, [A(1)]), (A(1), [1]),
        (A(T("double", "NaN")), [A(T("double", "NaN"))]),
        (A(T("date", "2026-01-01")), [A(T("date", "2026-01-01"))]),
    ],
    "element_at": [
        (A(1, 2, 3), [2]), (A(1, 2, 3), [-1]), (A(1, 2, 3), [3]), (A(1, 2, 3), [-3]),
        (A(1, 2, 3), [4]), (A(1, 2, 3), [-4]), (A(1, 2, 3), [0]), (A(), [1]),
        (N("array<int>"), [1]), (A(1, 2, 3), [N("int")]), (A(1, 2, 3), ["1"]),
        (A(1, 2, 3), [1.0]), (A(1, 2, 3), [3000000000]), (A(None, 1), [1]),
        (M([1, "a"]), [1]), (M([1, "a"]), [2]), (M(["a", 1]), ["b"]), (M(["a", 1]), ["a"]),
        (M([1, "a"]), ["1"]), (M([1, "a"]), [1.0]), (M([1, "a"]), [N("int")]),
        (N("map<int,string>"), [1]), (M([1, None]), [1]), (1, [1]), ("abc", [1]),
    ],
    "try_element_at": [
        (A(1, 2, 3), [2]), (A(1, 2, 3), [-1]), (A(1, 2, 3), [4]), (A(1, 2, 3), [0]),
        (A(1, 2, 3), [-4]), (A(1, 2, 3), [3]), (A(1, 2, 3), [-3]),
        (M([1, "a"]), [1]), (M([1, "a"]), [2]), (N("array<int>"), [1]),
        (A(1, 2, 3), [N("int")]), (A(1, 2, 3), ["1"]), (A(1, 2, 3), [1.0]),
        (M([1, "a"]), ["1"]), (M([1, "a"]), [N("int")]), (M(["a", 1]), ["b"]),
        (M(["a", 1]), ["a"]), (M([1, "a"]), [1.0]), (A(None, 1), [1]),
        (A("x", "y"), [2]), (A(A(1), A(2)), [2]), (1, [1]), ("abc", [1]),
        (A(1, 2, 3), [3000000000]), (M([1, None]), [1]),
    ],
    "map_contains_key": [
        (M([1, "a"]), [1]), (M([1, "a"]), [2]), (M([1, "a"]), [N("int")]),
        (N("map<int,string>"), [1]), (M([1, "a"]), ["1"]), (M([1, "a"]), [1.0]),
        (M(["a", 1]), [1]), (M(["a", 1]), ["a"]), (A(1), [1]), (1, [1]),
        (M([1, None]), [1]), (M([1, "a"], [2, "b"]), [2]),
        (M([T("date", "2026-01-01"), 1]), [T("date", "2026-01-01")]),
        (M([1, "a"]), [T("double", "1")]),
    ],
    "map_entries": [
        (M([1, "a"], [2, "b"]), []), (N("map<int,string>"), []), (M([1, None]), []),
        (A(1), []), (1, []), (M(["k", A(1, 2)]), []),
        (M([T("date", "2026-01-01"), T("decimal(5,2)", "1.50")]), []),
    ],
    # --- higher-order ---------------------------------------------------------
    "exists": [
        (A("abc", "xyz"), ["contains", "b"], "exists({0}, x -> contains(x, {2}))"),
        (A("abc", "xyz"), ["contains", "q"], "exists({0}, x -> contains(x, {2}))"),
        (A("abc", None), ["contains", "q"], "exists({0}, x -> contains(x, {2}))"),
        (A("abc", None), ["contains", "b"], "exists({0}, x -> contains(x, {2}))"),
        (A(1, None, 3), ["isnull"], "exists({0}, x -> x IS NULL)"),
        (A(1, 3), ["isnull"], "exists({0}, x -> x IS NULL)"),
        (A(), ["isnull"], "exists({0}, x -> x IS NULL)"),
        (N("array<int>"), ["isnull"], "exists({0}, x -> x IS NULL)"),
        (A(True, None), ["boolean"], "exists({0}, x -> x)"),
        (A(False, None), ["boolean"], "exists({0}, x -> x)"),
        (A(False, True), ["boolean"], "exists({0}, x -> x)"),
        (A(1, 2), ["abs"], "exists({0}, x -> abs(x))"),
        (A(1, 2, 3), ["equal_null", 2], "exists({0}, x -> x <=> {2})"),
        (A(1, None), ["equal_null", None], "exists({0}, x -> x <=> {2})"),
        (A(1, 2), ["isnotnull"], "exists({0}, x -> x IS NOT NULL)"),
        (1, ["isnull"], "exists({0}, x -> x IS NULL)"),
        (A(1, 2), ["bogus"], "exists({0}, x -> bogus(x))"),
        (A(T("double", "NaN")), ["isnan"], "exists({0}, x -> isnan(x))"),
    ],
    "forall": [
        (A("abc", "xyz"), ["contains", "b"], "forall({0}, x -> contains(x, {2}))"),
        (A("abc", "bz"), ["contains", "b"], "forall({0}, x -> contains(x, {2}))"),
        (A("abc", None), ["contains", "b"], "forall({0}, x -> contains(x, {2}))"),
        (A("abc", None, "q"), ["contains", "b"], "forall({0}, x -> contains(x, {2}))"),
        (A(1, None, 3), ["isnotnull"], "forall({0}, x -> x IS NOT NULL)"),
        (A(1, 3), ["isnotnull"], "forall({0}, x -> x IS NOT NULL)"),
        (A(), ["isnotnull"], "forall({0}, x -> x IS NOT NULL)"),
        (N("array<int>"), ["isnotnull"], "forall({0}, x -> x IS NOT NULL)"),
        (A(True, None), ["boolean"], "forall({0}, x -> x)"),
        (A(True, False, None), ["boolean"], "forall({0}, x -> x)"),
        (A(True, True), ["boolean"], "forall({0}, x -> x)"),
        (A(1, 2), ["abs"], "forall({0}, x -> abs(x))"),
        (A(1, 1), ["equal_null", 1], "forall({0}, x -> x <=> {2})"),
        (1, ["isnull"], "forall({0}, x -> x IS NULL)"),
    ],
    "zip_with": [
        (A(1, 2, 3), [A(10, 20, 30), "try_add"], "zip_with({0}, {1}, (x, y) -> try_add(x, y))"),
        (A(1, 2, 3), [A(10), "try_add"], "zip_with({0}, {1}, (x, y) -> try_add(x, y))"),
        (A(1, 2), [A(10, 20, 30), "try_add"], "zip_with({0}, {1}, (x, y) -> try_add(x, y))"),
        (A(1, 2), [A("a", "b"), "concat"], "zip_with({0}, {1}, (x, y) -> concat(x, y))"),
        (A(1, None), [A(10, 20), "try_add"], "zip_with({0}, {1}, (x, y) -> try_add(x, y))"),
        (N("array<int>"), [A(1), "try_add"], "zip_with({0}, {1}, (x, y) -> try_add(x, y))"),
        (A(1), [N("array<int>"), "try_add"], "zip_with({0}, {1}, (x, y) -> try_add(x, y))"),
        (A(), [A(), "try_add"], "zip_with({0}, {1}, (x, y) -> try_add(x, y))"),
        (A(1, 2), [A(3, 4), "equal_null"], "zip_with({0}, {1}, (x, y) -> x <=> y)"),
        (A(1, None), [A(1, None), "equal_null"], "zip_with({0}, {1}, (x, y) -> x <=> y)"),
        (A("a", None), [A("b", "c"), "nvl"], "zip_with({0}, {1}, (x, y) -> nvl(x, y))"),
        (A(1, 2), [A(3, 4), "bogus"], "zip_with({0}, {1}, (x, y) -> bogus(x, y))"),
        (1, [A(1), "try_add"], "zip_with({0}, {1}, (x, y) -> try_add(x, y))"),
        (A(1, 2), [A(2, 5), "greatest"], "zip_with({0}, {1}, (x, y) -> greatest(x, y))"),
    ],
    "map_filter": [
        (M(["abc", "b"], ["xyz", "q"]), ["contains"], "map_filter({0}, (k, v) -> contains(k, v))"),
        (M(["abc", "z"]), ["contains"], "map_filter({0}, (k, v) -> contains(k, v))"),
        (M(["abc", None], ["xyz", "x"]), ["contains"], "map_filter({0}, (k, v) -> contains(k, v))"),
        (M([1, 1], [2, 3]), ["equal_null"], "map_filter({0}, (k, v) -> k <=> v)"),
        (M([1, None]), ["equal_null"], "map_filter({0}, (k, v) -> k <=> v)"),
        (N("map<int,int>"), ["equal_null"], "map_filter({0}, (k, v) -> k <=> v)"),
        (M([1, 1]), ["abs"], "map_filter({0}, (k, v) -> abs(k))"),
        (M([1, 2]), ["bogus"], "map_filter({0}, (k, v) -> bogus(k, v))"),
        (A(1), ["equal_null"], "map_filter({0}, (k, v) -> k <=> v)"),
        (M(["abc", "a"], ["abd", "z"]), ["startswith"], "map_filter({0}, (k, v) -> startswith(k, v))"),
    ],
    "transform_keys": [
        (M([1, 10], [2, 20]), ["try_add"], "transform_keys({0}, (k, v) -> try_add(k, v))"),
        (M([1, 2], [2, 1]), ["try_add"], "transform_keys({0}, (k, v) -> try_add(k, v))"),
        (M(["a", "x"], ["b", "y"]), ["concat"], "transform_keys({0}, (k, v) -> concat(k, v))"),
        (M([1, 1], [2, 3]), ["nullif"], "transform_keys({0}, (k, v) -> nullif(k, v))"),
        (M([1, 2]), ["nullif"], "transform_keys({0}, (k, v) -> nullif(k, v))"),
        (M([1, None]), ["try_add"], "transform_keys({0}, (k, v) -> try_add(k, v))"),
        (N("map<int,int>"), ["try_add"], "transform_keys({0}, (k, v) -> try_add(k, v))"),
        (M([1, 2]), ["bogus"], "transform_keys({0}, (k, v) -> bogus(k, v))"),
        (A(1), ["try_add"], "transform_keys({0}, (k, v) -> try_add(k, v))"),
    ],
    "transform_values": [
        (M([1, 10], [2, 20]), ["try_add"], "transform_values({0}, (k, v) -> try_add(k, v))"),
        (M(["a", "x"], ["b", "y"]), ["concat"], "transform_values({0}, (k, v) -> concat(k, v))"),
        (M(["a", None]), ["concat"], "transform_values({0}, (k, v) -> concat(k, v))"),
        (N("map<int,int>"), ["try_add"], "transform_values({0}, (k, v) -> try_add(k, v))"),
        (M([1, 2]), ["bogus"], "transform_values({0}, (k, v) -> bogus(k, v))"),
        (A(1), ["try_add"], "transform_values({0}, (k, v) -> try_add(k, v))"),
        (M([1, 1]), ["nullif"], "transform_values({0}, (k, v) -> nullif(k, v))"),
        (M([1, 4]), ["greatest"], "transform_values({0}, (k, v) -> greatest(k, v))"),
    ],
    # --- JSON -----------------------------------------------------------------
    "json_tuple": [
        ('{"a":1,"b":"x"}', ["a", "b"], jt(2)),
        ('{"a":1,"b":"x"}', ["a", "c"], jt(2)),
        ('{"a":{"x":1},"b":[1,2]}', ["a", "b"], jt(2)),
        ('{"a":null}', ["a"], jt(1)),
        ('{"a":true,"b":1.50,"c":1e3}', ["a", "b", "c"], jt(3)),
        ('not json', ["a"], jt(1)),
        (STR_NULL(), ["a"], jt(1)),
        ('{"a":1}', [STR_NULL()], jt(1)),
        ('{"a":1}', [1], jt(1)),
        ('{"a":1,"A":2}', ["A", "a"], jt(2)),
        ('{"a":1,"a":2}', ["a"], jt(1)),
        ('[1,2]', ["a"], jt(1)),
        ('', ["a"], jt(1)),
        ('{"a":"é\\n"}', ["a"], jt(1)),
        ('{"a b":1}', ["a b"], jt(1)),
        ('{"a":1}', ["a", "a"], jt(2)),
        ('{"a.b":1}', ["a.b"], jt(1)),
        ('{"a":"x"} trailing', ["a"], jt(1)),
        ('{"a":[1, 2 , {"b" : 1}]}', ["a"], jt(1)),
        ('{"a":1.0E2}', ["a"], jt(1)),
        ('{"a":12345678901234567890123}', ["a"], jt(1)),
        ('{"a":"\\u0041"}', ["a"], jt(1)),
        ('{"a":{"b":"x"}}', ["a"], jt(1)),
        ('{"a":1,}', ["a"], jt(1)),
        ('{"a":01}', ["a"], jt(1)),
        ('{"a":1', ["a"], jt(1)),
        ('{"a":false}', ["a"], jt(1)),
        ('{"a":-0}', ["a"], jt(1)),
        ('{"a":"","b":1}', ["a"], jt(1)),
        ('  {"a":1}', ["a"], jt(1)),
        ('{"a":[]}', ["a"], jt(1)),
        ('{"a":{"b":"x\\ty","c":"q\\"r"}}', ["a"], jt(1)),
        ('{"a":"x\ty"}', ["a"], jt(1)),
        ('{"a":0.5,"b":-1.0e-5}', ["a", "b"], jt(2)),
        ('{"a":[1.50,2e2,-0]}', ["a"], jt(1)),
    ],
    "json_object_keys": [
        ('{"a":1,"b":{"c":2}}', []), ('{}', []), ('[1]', []), ('not json', []),
        (STR_NULL(), []), ('', []), ('{"a":1,"a":2}', []), ('{"a":1} x', []),
        ('1', []), ('null', []), ('{"":1}', []), ('{"é":1}', []),
        ('{"a":NaN}', []), ('{"a":1,}', []), ('{"a":1', []), ('{"a":1,"b"', []),
        ('{a:1}', []), ('{"a":{"b":1,"c":[1,{"d":2}]},"e":2}', []),
        ('  {"a":1}', []), ('{"a":1}{"b":2}', []), ('{"a\\u0041":1}', []), (5, []),
        ('{"a":"x\ty"}', []),
    ],
    "schema_of_json": [
        ('{"a":1,"b":"x"}', []), ('[1,2]', []), ('{"a":[{"b":1.5}],"c":null}', []),
        ('1', []), ('"x"', []), ('null', []), ('not json', []), (STR_NULL(), []),
        ('{"a":1,"a":"x"}', []), ('{}', []), ('[]', []),
        ('{"a":12345678901234567890}', []), ('{"a":1.5e3}', []), ('{"a":true}', []),
        ('[1,"a"]', []), ('{"a":{"b":{}}}', []), ('{"a":3000000000}', []),
        ('{"a":1.0}', []), ('{"a":0.5,"b":-1}', []), ('{"B":1,"a":2}', []),
        ('{"a":[]}', []), ('{"a":[null]}', []), ('{"a":[1,null]}', []),
        ('{"a":[1,2.5]}', []), ('[{"a":1},{"b":2}]', []), ('{"a":"2026-01-01"}', []),
        ('{"a b":1}', []), ('{"b":1,"a":2}', []), ('{"b":1,"B":2,"a":3}', []),
        ('[1,true]', []), ('[1,[1]]', []), ('[{"a":1},[1]]', []), ('[[1],[2.5]]', []),
        ('[1.5, 12345678901234567890]', []), ('[12345678901234567890, 1]', []),
        ('{"a":123456789012345678901234567890123456789}', []), ('{"a":1e400}', []),
        ('{"a":-0}', []), ('{"a":0.0000001}', []), ('{"a":[{"b":1},{"b":"x"}]}', []),
        ('{"a":[[]]}', []), ('{"a":[{}]}', []), ('[{},{"a":1}]', []), ('{"a":{}}', []),
        ('{"a":{},"b":1}', []), ('[true,null]', []), ('[null]', []),
        ('{"a":null,"b":[null]}', []), ('[1,2.5,"x"]', []), ('{"a":"x","a":"y"}', []),
        ('{"":1}', []), ('{"a.b":1,"c-d":2,"1x":3,"é":4}', []), ('{"`":1}', []),
        ('{"a":9223372036854775807}', []), ('{"a":9223372036854775808}', []),
        ('{"a":-9223372036854775809}', []), ('{"a":1.5e-3}', []),
        ('{"a":[1,"a",true]}', []), ('true', []), ('1.5', []), ('{"a":1} trailing', []),
        ('', []), ('{"_x":1,"a1":2,"1":3,"A_b":4}', []),
        ('[{}]', []), ('{"a":[1,[2]]}', []), ('{"a":[[1],{"b":2}]}', []),
        ('{"a":{"b":1},"c":[{"d":[1.5]}]}', []), ('{"a":"x\ty"}', []),
        
    ],
    # --- CSV ------------------------------------------------------------------
    "from_csv": [
        ('1,abc', ['a INT, b STRING']), ('1', ['a INT, b STRING']),
        ('1,abc,3', ['a INT, b STRING']), ('x,abc', ['a INT, b STRING']),
        ('', ['a INT, b STRING']), (STR_NULL(), ['a INT, b STRING']),
        ('1,abc', [None]), ('1,"a,b"', ['a INT, b STRING']),
        ('1,', ['a INT, b STRING']), (',', ['a INT, b STRING']),
        ('1.5,2026-01-02,true', ['a DOUBLE, b DATE, c BOOLEAN']),
        ('1.5,2026-01-02 10:00:00,true', ['a DECIMAL(5,2), b TIMESTAMP, c BOOLEAN']),
        ('1.5,2026-01-02T10:00:00Z,true', ['a DECIMAL(5,2), b TIMESTAMP, c BOOLEAN']),
        ('1.5,2026-01-02T10:00:00.123Z,true', ['a DECIMAL(5,2), b TIMESTAMP, c BOOLEAN']),
        ('1.5,2026-01-02T10:00:00,true', ['a DECIMAL(5,2), b TIMESTAMP, c BOOLEAN']),
        ('1.555,x,true', ['a DECIMAL(5,2), b STRING, c BOOLEAN']),
        ('1234.5,x,true', ['a DECIMAL(5,2), b STRING, c BOOLEAN']),
        ('1,abc', ['a INT']), ('1,abc', ['INT']), ('1,abc', ['not a schema']),
        ('1,abc', ['a ARRAY<INT>']), ('1,abc', ['a INT, a STRING']),
        ('1,abc', ['a INT, b MAP<INT,INT>']), ('1,abc', ['a INT, b STRUCT<c:INT>']),
        ('  1 , abc ', ['a INT, b STRING']), ('99999999999,abc', ['a INT, b STRING']),
        ('1,abc', ['a BIGINT, b STRING']), ('300,abc', ['a TINYINT, b STRING']),
        ('1,abc', ['`a b` INT, b STRING']), ('NULL,abc', ['a INT, b STRING']),
        ('1,"",x', ['a INT, b STRING, c STRING']), 
        ('1,abc', [123]), (1, ['a INT']),
        ('1,abc', ['a INT, b STRING', M(["sep", "|"])]),
        ('1|abc', ['a INT, b STRING', M(["sep", "|"])]),
        ('1||abc', ['a INT, b STRING', M(["sep", "||"])]),
        ('1,abc', ['a INT, b STRING', M(["nullValue", "abc"])]),
        ('1,abc', ['a INT, b STRING', M(["nullValue", "1"])]),
        ('1,abc', ['a INT, b STRING', M(["emptyValue", "E"])]),
        ('1,""', ['a INT, b STRING', M(["emptyValue", "E"])]),
        ('1,', ['a INT, b STRING', M(["emptyValue", "E"])]),
        ('1,""', ['a INT, b STRING', M(["nullValue", "NA"])]),
        ('1,', ['a INT, b STRING', M(["nullValue", "NA"])]),
        ('1,abc', ['a INT, b STRING', M(["mode", "PERMISSIVE"])]),
        ('x,abc', ['a INT, b STRING', M(["mode", "DROPMALFORMED"])]),
        ('x,abc', ['a INT, b STRING', M(["mode", "FAILFAST"])]),
        ('1;abc', ['a INT, b STRING', M(["delimiter", ";"])]),
        ('1;abc', ['a INT, b STRING', M(["SEP", ";"])]),
        ('1,abc', ['a INT, b STRING', M(["sep", 1])]),
        ('1,abc', ['a INT, b STRING', "x"]),
        ('1,abc', ['a INT, b STRING', None]),
        ('true,False,TRUE,1', ['a BOOLEAN, b BOOLEAN, c BOOLEAN, d BOOLEAN']),
        ('1e3,NaN,inf,-Infinity', ['a DOUBLE, b DOUBLE, c DOUBLE, d DOUBLE']),
        ('Inf,-Inf,Infinity,x', ['a DOUBLE, b DOUBLE, c DOUBLE, d DOUBLE']),
        ('1.5,2', ['a DOUBLE, b DOUBLE']),
        ('.5,5.,-1.5e2', ['a DOUBLE, b DOUBLE, c DOUBLE']),
        ('1.5f,2d', ['a DOUBLE, b DOUBLE']),
        ('0x1,07,+5,-3', ['a INT, b INT, c INT, d INT']),
        ('1.0,2', ['a INT, b INT']),
        ('2026-1-2,20260102', ['a DATE, b DATE']),
        ('2026-01-02', ['a TIMESTAMP']), ('2026-01-02 10:11:12', ['a TIMESTAMP']),
        ('abc', ['a DATE']), ('1,2', ['a INT, b INT']), ('1,2,3,4', ['a INT, b INT']),
        ('a,b', ['a STRING, b STRING']),

        (' ,x', ['a STRING, b STRING']), ('é,日本', ['a STRING, b STRING']), ('1,2', ['a INT, b STRING,']),
        ('1,abc', ['a int, b string']), ('1,abc', ['a Int, b String']),
        ('1,abc', ['a integer, b varchar(5)']), ('1,abc', ['a: INT, b: STRING']),
        ('1,abc', ['a INT NOT NULL, b STRING']), ('1,abc', ['a INT, b BINARY']),
        ('1,abc', ['a INT, b VOID']), ('1,abc', ['a INT, b TIMESTAMP_NTZ']),
        ('1,abc', ['a STRUCT<x:INT>']), ('1,abc', ['a INT, b STRING', M(["sep", ""])]),
        ('  ', ['a STRING']), ('a,', ['a STRING, b STRING']),
        ('1,2.5', ['a FLOAT, b FLOAT']), ('0.1', ['a FLOAT']),
        ('"x","y"', ['a STRING, b STRING']), ('"1",2', ['a INT, b INT']),
        ('x;"y;z"', ['a STRING, b STRING', M(["sep", ";"])]),
        ('1,2', ['a SMALLINT, b TINYINT']), ('40000,2', ['a SMALLINT, b TINYINT']),
        ('true', ['a BOOLEAN', M(["nullValue", "true"])]),
    ],
    "to_csv": [
        (S(["a", 1], ["b", "x"]), []), (S(["a", 1], ["b", "x"]), [M()]),
        (S(["a", None], ["b", "x"]), []), (S(["a", 1], ["b", "x,y"]), []),
        (S(["a", 1], ["b", 'x"y']), []), (S(["a", 1], ["b", ""]), []),
        (S(["a", 1.5], ["b", True]), []),
        (S(["a", T("date", "2026-01-02")], ["b", T("timestamp", "2026-01-02 10:00:00")]), []),
        (S(["a", T("timestamp", "2026-01-02 10:00:00.5")]), []),
        (S(["a", T("timestamp", "2026-01-02 10:00:00.123456")]), []),
        (S(["a", T("timestamp", "0001-01-01 00:00:00")]), []),
        (S(["a", 1], ["b", "x"]), [M(["sep", ";"])]),
        (N("struct<a:int>"), []), 
 (A(1), []), (1, []), ("x", []),
        (S(["a", 1], ["b", "x"]), [None]), (S(["a", "  x  "]), []),
        (S(["a", "x\ny"]), []), (S(["a", T("double", "1.0")], ["b", T("double", "1e20")]), []),
        (S(["a", T("decimal(5,2)", "1.50")]), []),
        (S(["a", 1], ["b", None]), [M(["nullValue", "NA"])]),
        (S(["a", 1], ["b", None]), [M(["emptyValue", "E"])]),
        (S(["a", 1], ["b", ""]), [M(["emptyValue", "E"])]),
        (S(["a", T("double", "1e-5")], ["b", T("double", "NaN")], ["c", T("double", "Infinity")]), []),
        (S(["a", T("double", "100000")], ["b", T("double", "1.0E7")], ["c", T("double", "123456789.5")]), []),
        (S(["a", T("double", "-0.0")], ["b", T("double", "0.1")]), []),
        (S(["a", "x|y"], ["b", "y"]), [M(["sep", "|"])]),
        (S(["a", "x,y"], ["b", "y"]), [M(["sep", "|"])]),
        (S(["a", "x;y"]), [M(["delimiter", ";"])]),
        (S(["a", 1], ["b", "x"]), [M(["SEP", ";"])]),
        (S(["a", "x y"], ["b", " z"]), []), (S(["a", "x\ty"]), []), (S(["a", "x\\y"]), []),
        (S(["a", "x\ry"]), []), (S(["a", "#x"]), []), (S(["a", " "]), []),
        (S(["a", "   x"]), []), (S(["a", "x   "]), []), (S(["a", ""]), []),
        (S(["a", None]), []), (S(["a", None], ["b", None]), []),
        (S(["a", ""]), [M(["nullValue", "NA"])]), (S(["a", None]), [M(["emptyValue", "E"])]),
        (S(["a", "NA"]), [M(["nullValue", "NA"])]),
        (S(["a", True], ["b", False]), []),
        (S(["a", T("decimal(10,3)", "-5")]), []),
        (S(["a", T("decimal(10,8)", "0.000001")]), []),
        
        (S(["a", 1]), [M(["sep", 1])]), (S(["a", 1]), ["x"]),
        (S(["a", "é"], ["b", "日本"]), []), (S(["a", N("int")]), []),
        (M(["a", 1]), []), (S(["a", 1], ["b", "x"]), [M(["sep", ""])]),
    ],
    # --- binary ---------------------------------------------------------------
    "to_binary": [
        ('616263', ['hex']), ('616263', ['HEX']), ('abc', ['utf-8']), ('abc', ['UTF-8']),
        ('abc', ['utf8']), ('YWJj', ['base64']), ('YWJj', ['BASE64']), ('abc', []),
        ('616263', []), ('abc', ['ascii']), ('abc', ['utf-16']), ('abc', ['bogus']),
        ('abc', [None]), (STR_NULL(), ['hex']), ('abc', ['hex']), ('1', ['hex']),
        ('zz', ['hex']), ('', ['hex']), ('!!!', ['base64']), ('YWJ', ['base64']),
        ('YQ==', ['base64']),
        ('YQ', ['base64']), ('é', ['utf-8']), (616263, ['hex']), ('abc', [1]),
        ('', ['base64']), ('', ['utf-8']), ('Y', ['base64']), ('YQ=', ['base64']),
        ('=YQ', ['base64']), ('YQ==YQ==', ['base64']), ('YWJj=', ['base64']),
        ('YW-_', ['base64']), ('====', ['base64']), ('Y===', ['base64']),
        ('ab!c', ['base64']), ('YQ==\n', ['base64']), ('YWJjZA==', ['base64']),
        ('YWJjZA=', ['base64']), ('YWJjZA', ['base64']), ('YWJjZ', ['base64']),
        ('=', ['base64']), ('é', ['base64']), ('abc', ['hex', 'x']),
        (T("double", "1.5"), ['hex']), (True, ['hex']), ('ABCDEF', ['hex']),
        ('0a0B', ['hex']), (' 61', ['hex']), ('61 ', ['hex']), ('+1', ['hex']),
    ],
    "try_to_binary": [
        ('616263', ['hex']), ('abc', ['hex']), ('zz', ['hex']), ('!!!', ['base64']),
        ('YWJ', ['base64']), ('abc', ['utf-8']), ('abc', ['bogus']), ('abc', ['ascii']),
        (STR_NULL(), ['hex']), ('abc', [None]), ('abc', []), ('616263', []),
        ('', []), ('', ['hex']), ('', ['base64']), ('YQ=', ['base64']), ('Y', ['base64']),
        (T("double", "1.5"), ['hex']), ('YWJj', ['base64']), ('YQ==YQ==', ['base64']),
    ],
    "binary": [
        ('abc', []), ('', []), (STR_NULL(), []), (123, []), (T("bigint", "123"), []),
        (1.5, []), (True, []), (T("date", "2026-01-01"), []),
        (T("timestamp", "2026-01-01 00:00:00"), []), (A(1), []), ('é', []),
    ],
}
for _fn, _variants in NESTED.items():
    CASES.setdefault(_fn, []).extend(_variants)

# Spark answers and this engine refuses, by design, for the nested families
# (none of these is emitted; the reason is written down here):
#  - arrays_zip and struct name their fields positionally ("0", "col1"): Spark
#    uses the column's own name for a bare column reference, which the engine
#    cannot see. With literal operands the two agree, and those are the cases.
#  - from_csv/to_csv/schema_of_json options other than the ones implemented,
#    quoting forms with doubled or escaped quotes, multi-line records.
#  - json_tuple/json_object_keys on single-quoted JSON; schema_of_json on NaN.
#  - base64 text carrying whitespace.


# Things this suite cannot ask, kept here so the reason is written down.
#
# DESIGN_REFUSALS are functions where Spark answers and this engine refuses on
# purpose; a case would be "Spark answered, Go errored", which the gate rightly
# reports as a divergence and which known-divergences.json (types only) may not
# carry. NOT_IN_SPARK are names this engine registers that Spark's catalog does
# not have, so there is nothing to compare against. Neither is emitted.
DESIGN_REFUSALS = {
    # $.* over an object is refused with INVALID_PATH, where Spark answers null.
    "get_json_object": [('{"a":1,"b":2}', ["$.*"])],
    # Java-only regex syntax: RE2 has no lookaround, backreferences or
    # possessive quantifiers, and the pattern is refused with INVALID_PATTERN.
    "regexp_replace": [("foobar", ["foo(?=bar)", "X"]), ("aa", ["(a)\\1", "X"])],
}
DESIGN_REFUSALS["randstr"] = [(10, [])]  # no seed: refused, like rand(), because it cannot be reproduced

# sentences() follows Unicode UAX #29, where Spark follows the JVM's locale
# break iterators. Most text segments the same way under both; the cases that
# do not are kept here on purpose, each pinned in known-divergences.json with
# both answers (class "uax29-segmentation") and listed in
# docs/SPARK-DIFFERENCES.md, so a change on either side is noticed.
CASES["sentences"] = [
    # Agreement: plain prose, nulls, empties, locales, apostrophes, numbers.
    ("Hi there! Good morning.", []),
    (None, []),
    ("", []),
    ("   ", []),
    ("...", []),
    ("Hi there", [None]),
    ("Hi there", [None, None]),
    ("Hi there", ["en", None]),
    ("Hi there", [None, "US"]),
    ("Hi there", ["en"]),
    ("Hi there", ["en", "US"]),
    ("Hello world", ["de", "DE"]),
    ("Hello world", ["xx", "YY"]),
    ("Hello world", ["", ""]),
    (123, []),
    ("Mr. Smith went to Washington. He arrived at 3.30 p.m. today.", []),
    ("He said \"Stop.\" Then he left.", []),
    ("e.g. this is a test. And i.e. another.", []),
    ("U.S.A. is big. Really.", []),
    ("don't can't won't", []),
    ("Hello.World. hello. world", []),
    ("One.\nTwo", []),
    ("Hi.\r\nBye", []),
    ("Is it? yes! no.", []),
    ("  Hi.  ", []),
    ("Hi.  Bye", []),
    ("Hi... Bye", []),
    ("(Hi.) Bye", []),
    ("ok?!  Fine", []),
    ("x1 1x a1b2", []),
    ("3.5 4,5 1/2 -7 +8", []),
    ("O'Brien's dog", []),
    ("rock'n'roll", []),
    ("www.example.com is a site. Visit.", []),
    ("foo...bar", []),
    ("caf\u00e9 na\u00efve r\u00e9sum\u00e9", []),
    ("\u0393\u03b5\u03b9\u03b1 \u03c3\u03bf\u03c5. \u039a\u03b1\u03bb\u03ac;", []),
    ("\u041f\u0440\u0438\u0432\u0435\u0442 \u043c\u0438\u0440. \u041a\u0430\u043a \u0434\u0435\u043b\u0430?", []),
    ("\u0645\u0631\u062d\u0628\u0627 \u0628\u0627\u0644\u0639\u0627\u0644\u0645. \u0643\u064a\u0641 \u062d\u0627\u0644\u0643\u061f", []),
    ("\uc548\ub155\ud558\uc138\uc694. \ubc18\uac11\uc2b5\ub2c8\ub2e4.", []),
    ("\U0001F600 smile \U0001F600.", []),
    ("He said, \u201cStop.\u201d Then left.", []),
    ("Hi\u2029Bye", []),
    ("one\ttwo", []),
    # Divergence: UAX #29 breaks a sentence after every line feed, where the
    # JVM reads a lone line feed as a space.
    ("first line\nsecond line", []),
    ("Hi\n\nBye", []),
    # Divergence: hyphen and dash split a word under UAX #29.
    ("baz-qux well-known", []),
    ("Wait\u2014what? OK", []),
    # Divergence: the JVM folds a currency or percent sign into the number,
    # then drops the "$3.50" word for not starting with a letter or digit.
    ("The price is $3.50, isn't it? Yes.", []),
    ("10% off", []),
    # Divergence: a colon between letters is MidLetter under UAX #29.
    ("a;b:c", []),
    # Divergence: a leading underscore is part of the word under UAX #29.
    ("_foo bar", []),
    # Divergence: Han and Hiragana are one word per character under UAX #29;
    # the JVM keeps a run of them together.
    ("\u6211\u4eec\u5728\u8fd9\u91cc\u3002\u4f60\u597d\u5417\uff1f", []),
    ("\u30ab\u30bf\u30ab\u30ca \u3072\u3089\u304c\u306a \u6f22\u5b57", []),
    # Divergence: Thai needs a dictionary UAX #29 does not have.
    ("\u0e2a\u0e27\u0e31\u0e2a\u0e14\u0e35\u0e04\u0e23\u0e31\u0e1a \u0e1c\u0e21", []),
    # Divergence: the Devanagari danda ends a sentence under UAX #29.
    ("\u0928\u092e\u0938\u094d\u0924\u0947 \u0926\u0941\u0928\u093f\u092f\u093e\u0964 \u0915\u0948\u0938\u0947 \u0939\u094b?", []),
]
# --- decimals wider than 18 digits: decimal(19..38, s) -----------------------
# The 128-bit path end to end: casts in and out, Spark's result types for the
# arithmetic (allowPrecisionLoss, the six-place floor), one HALF_UP rounding, a
# null from the try_ forms past 38 digits, rounding functions, comparisons,
# rendering and hashing. Every operand is typed, so Spark and this engine agree
# on the precision as well as the scale.
def D(p, s, value):
    return T("decimal(%d,%d)" % (p, s), value)


NINES38 = "9" * 38
WIDE = "12345678901234567890.0123456789"     # 30 digits at scale 10
NEG_WIDE = "-98765432109876543210.98"        # 22 digits at scale 2


def wide_cases():
    c = {}
    c["cast"] = [
        (WIDE, ["decimal(38,10)"], "CAST({0} AS DECIMAL(38,10))"),
        (WIDE, ["decimal(30,2)"], "CAST({0} AS DECIMAL(30,2))"),
        ("123456789012345678901234567890", ["decimal(20,2)"], "CAST({0} AS DECIMAL(20,2))"),
        (NINES38, ["decimal(38,0)"], "CAST({0} AS DECIMAL(38,0))"),
        ("1" + "0" * 38, ["decimal(38,0)"], "CAST({0} AS DECIMAL(38,0))"),
        # A value below 1e-37 is not here: pyspark hands it to Python as
        # 1.0E-38-style text with one extra place, an artefact of the bridge.
        ("-0.12345678901234567890123456789012345678", ["decimal(38,38)"], "CAST({0} AS DECIMAL(38,38))"),
        ("123.456", ["decimal"], "CAST({0} AS DECIMAL)"),
        ("123.5", ["decimal"], "CAST({0} AS DECIMAL)"),
        (D(38, 10, "12345678901234567.8950000000"), ["decimal(20,2)"], "CAST({0} AS DECIMAL(20,2))"),
        (D(38, 10, "-12345678901234567.8950000000"), ["decimal(20,2)"], "CAST({0} AS DECIMAL(20,2))"),
        (D(38, 10, WIDE), ["decimal(18,2)"], "CAST({0} AS DECIMAL(18,2))"),
        (D(30, 2, NEG_WIDE[:-3] + ".98"), ["bigint"], "CAST({0} AS BIGINT)"),
        (D(30, 2, "922337203685477580.79"), ["bigint"], "CAST({0} AS BIGINT)"),
        (D(30, 2, "-2147483648.99"), ["int"], "CAST({0} AS INT)"),
        (D(38, 10, WIDE), ["double"], "CAST({0} AS DOUBLE)"),
        (D(38, 10, WIDE), ["string"], "CAST({0} AS STRING)"),
        (D(38, 2, "0.00"), ["boolean"], "CAST({0} AS BOOLEAN)"),
        (D(38, 2, "-0.01"), ["boolean"], "CAST({0} AS BOOLEAN)"),
        (T("bigint", -9223372036854775808), ["decimal(38,10)"], "CAST({0} AS DECIMAL(38,10))"),
        (T("double", 1.5e20), ["decimal(38,4)"], "CAST({0} AS DECIMAL(38,4))"),
        (T("double", 1e40), ["decimal(38,0)"], "CAST({0} AS DECIMAL(38,0))"),
        (D(18, 2, "9999999999999999.99"), ["decimal(38,20)"], "CAST({0} AS DECIMAL(38,20))"),
    ]
    c["try_cast"] = [
        ("123456789012345678901234567890", ["decimal(20,2)"], "TRY_CAST({0} AS DECIMAL(20,2))"),
        (WIDE, ["decimal(38,10)"], "TRY_CAST({0} AS DECIMAL(38,10))"),
    ]
    c["decimal"] = [(WIDE, []), ("1234567890.4", [])]
    c["typeof"] = [(D(38, 10, WIDE), []), (D(19, 0, "1"), [])]
    c["string"] = [(D(38, 38, "0.12345678901234567890123456789012345678"), [])]
    c["bigint"] = [(D(38, 0, "12345678901234567890123"), []), (D(25, 3, "-12345678901234.999"), [])]
    c["double"] = [(D(38, 10, WIDE), []), (D(38, 0, NINES38), [])]
    # Arithmetic: the result type and the one rounding into it.
    c["try_add"] = [
        (D(38, 10, "1.5"), [D(38, 10, "2.5")]),
        (D(38, 0, NINES38), [D(38, 0, "1")]),
        (D(18, 2, "9999999999999999.99"), [D(18, 2, "0.01")]),
        (D(38, 10, WIDE), [D(30, 2, NEG_WIDE)]),
        (D(38, 0, "1" + "0" * 37), [D(38, 38, "0.5")]),
        (D(20, 0, "99999999999999999999"), [1]),
    ]
    c["try_subtract"] = [
        (D(30, 2, NEG_WIDE), [D(38, 10, WIDE)]),
        (D(38, 0, "-" + NINES38), [D(38, 0, "1")]),
    ]
    c["try_multiply"] = [
        (D(38, 10, "1.0000005"), [D(38, 10, "1")]),
        (D(20, 2, "12345678901234567.89"), [D(20, 2, "98765.43")]),
        (D(38, 0, "1" + "0" * 37), [D(38, 0, "10")]),
        (D(10, 2, "12345678.91"), [D(10, 2, "98765432.19")]),
        (D(38, 36, "0.333333333333333333333333333333333333"), [D(38, 37, "3.0000000000000000000000000000000000015")]),
        # An INT operand is decimal(10,0) in Spark's rules. A BIGINT one is
        # decimal(20,0), which this engine (one integer width) cannot tell
        # from a value: see SPARK-DIFFERENCES, "Integers have one width".
        (D(30, 10, "-12345678901234567890.0123456789"), [T("int", 3)]),
    ]
    c["try_divide"] = [
        (D(38, 0, "1"), [D(38, 0, "3")]),
        (D(10, 2, "2"), [D(10, 2, "3")]),
        (D(38, 10, WIDE), [D(38, 10, "0")]),
        (D(38, 0, "4769461607219884961467770034034042745"), [D(38, 0, "6207314665323399157125610840774873214")]),
        (D(38, 0, "1464709211237378152563735819666056194"), [D(38, 0, "2187708627836282326546708367841103771")]),
        (D(38, 35, "1.00000000000000000000000000000000000"), [D(38, 0, "3")]),
        (D(38, 0, NINES38), [D(38, 0, "100")]),
        (D(20, 4, "-12345678901234.5678"), [D(5, 1, "-0.7")]),
    ]
    c["mod"] = [
        (D(30, 3, "12345678901234567890.123"), [D(5, 2, "7")]),
        (D(38, 0, "4769461607219884961467770034034042745"), [D(38, 0, "62073146653233991571256108407748")]),
        (D(38, 10, "-" + WIDE), [D(20, 1, "123456789.5")]),
    ]
    c["try_mod"] = [(D(38, 2, "1234567890123456789012.34"), [D(38, 2, "0")])]
    c["pmod"] = [(D(38, 0, "-12345678901234567890123"), [D(10, 0, "7")]),
                 (D(30, 5, "-1234567890123456789.12345"), [D(30, 5, "-0.00007")])]
    c["div"] = [(D(38, 0, "12345678901234567890123"), [D(38, 0, "1000000")], "{0} div {1}")]
    # Sign changes and rounding functions.
    c["abs"] = [(D(38, 10, "-" + WIDE), [])]
    # Spark negates through a 34-digit MathContext, so -x of a value with more
    # than 34 significant digits is rounded (or raises); this engine negates
    # exactly. See SPARK-DIFFERENCES. The cases stay within 34 digits.
    c["negative"] = [(D(38, 0, "9" * 34), [])]
    c["positive"] = [(D(30, 2, NEG_WIDE), [])]
    c["round"] = [(D(38, 10, WIDE), [4]), (D(38, 10, WIDE), [-3]), (D(38, 10, WIDE), [12]),
                  (D(30, 2, "-123456789012345678901234567.85"), [1]), (D(38, 0, NINES38), [-1])]
    c["bround"] = [(D(30, 2, "123456789012345678901234567.25"), [1]),
                   (D(30, 2, "123456789012345678901234567.35"), [1])]
    c["floor"] = [(D(38, 10, "-" + WIDE), []), (D(38, 10, WIDE), [3]), (D(38, 10, WIDE), [-5])]
    c["ceil"] = [(D(38, 10, WIDE), []), (D(38, 10, "-" + WIDE), [2])]
    c["sign"] = [(D(38, 10, "-" + WIDE), [])]
    # Comparisons: the ones Spark spells as functions.
    c["greatest"] = [(D(38, 10, WIDE), [D(30, 2, NEG_WIDE)]), (D(38, 0, NINES38), [D(38, 0, "-1")])]
    c["least"] = [(D(38, 10, WIDE), [D(30, 2, NEG_WIDE)])]
    c["nullif"] = [(D(38, 10, WIDE), [D(30, 10, WIDE)])]
    c["equal_null"] = [(D(38, 10, WIDE), [D(38, 2, "12345678901234567890.01")])]
    # Rendering and hashing: the type decides, not the value.
    c["format_number"] = [(D(38, 10, WIDE), [2]), (D(30, 2, NEG_WIDE), [0]),
                          (D(38, 10, "12345678901234567890.0050000000"), [2])]
    c["to_char"] = [(D(30, 2, "1234567890123456789012345678.91"), ["9999999999999999999999999999.99"]),
                    (D(30, 2, NEG_WIDE), ["S99999999999999999999999.99"])]
    c["to_number"] = [("1234567890123456789012.34", ["9999999999999999999999.99"]),
                      ("-12345678901234567890123456789012345678", ["S99999999999999999999999999999999999999"])]
    c["hash"] = [(D(38, 10, WIDE), []), (D(38, 2, "1.50"), []), (D(18, 2, "1.50"), []),
                 (D(19, 0, "-1"), []), (D(38, 0, "-" + NINES38), [])]
    c["xxhash64"] = [(D(38, 10, WIDE), []), (D(38, 2, "1.50"), [])]
    return c


for _fn, _variants in wide_cases().items():
    CASES.setdefault(_fn, [])
    CASES[_fn] = CASES[_fn] + _variants

NOT_IN_SPARK = ["convert_tz", "sha256", "now_utc"]

def main():
    dups = repeated_keys(__file__)
    if dups:
        for key, first, again in dups:
            print(f"{__file__}:{again}: {key!r} repeats the key on line {first};"
                  " merge the variants into one entry", file=sys.stderr)
        sys.exit(1)
    out = []
    seen = set()
    for fn, variants in sorted(CASES.items()):
        for v in variants:
            # The same probe written in two sections is one case: the gate
            # refuses a suite that asks one question twice.
            key = json.dumps([fn, v], sort_keys=True)
            if key in seen:
                continue
            seen.add(key)
            owner, args = v[0], v[1]
            case = {"fn": fn, "owner": owner, "args": args}
            # An optional third element is Spark's own spelling of the call,
            # for functions whose SQL form is not f(owner, args...).
            if len(v) > 2:
                case["sql"] = v[2]
            # An optional fourth element names bare column operands:
            # {"owner": "a", "args": ["", "b"]} (see cmd/conformance).
            if len(v) > 3:
                if v[3].get("owner"):
                    case["ownerName"] = v[3]["owner"]
                if v[3].get("args"):
                    case["argNames"] = v[3]["args"]
            out.append(case)
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
