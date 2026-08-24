"""Generate conformance cases: one or more inputs per implemented function.

Inputs are chosen to hit the edges that differ between engines rather than the
happy path — a domain error, a negative length, an empty string, a null — since
the happy path is where two implementations are most likely to already agree.
"""
import json

# fn -> list of (owner, [args...])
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
    "hex": [("abc", [])], "unhex": [("616263", [])],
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
    "convert_tz": [("2026-06-01 12:00:00", ["America/New_York", "UTC"]),
                   ("2026-06-01 12:00:00", ["UTC", "Asia/Kolkata"])],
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
        ("https://example.com/p?q=hello", ["QUERY:q"]),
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
    "sha": [("abc", [])], "sha1": [("abc", [])], "sha256": [("abc", [])],

    # --- hex of an integer reads its digits -----------------------------------------------
    "hex": [(255, []), ("AB", [])],

    # --- integer arithmetic -----------------------------------------------------------------
    "mod": [(-7, [3]), (7, [3]), (7, [0])],
    "shiftleft": [(1, [3])], "shiftright": [(16, [2])],
    "shiftrightunsigned": [(-1, [60]), (-8, [1])],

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
    # get_json_object answers the document's own rendering: strings keep
    # their quotes, missing paths answer null.
    "get_json_object": [
        ('{"name":"Acme","open":true}', ["$.name"]),
        ('{"name":"Acme"}', ["$['name']"]),
        ('{"n": 5}', ["$.n"]),
        ('{"flag": true}', ["$.flag"]),
        ('{"a":{"b":{"c":"deep"}}}', ["$.a.b.c"]),
        ('{"list":[1,2,3]}', ["$.list[1]"]),
        ('{"list":[1,2,3]}', ["$.list[*]"]),
        ('{"a":1,"b":2}', ["$.*"]),
        ('{"missing":"no"}', ["$.absent"]),
        ('{"a":null}', ["$.a"]),
        ('{not json', ["$.a"]),
        ('{"x":"y"}', ["$"]),
    ],
    "json_array_length": [
        ('{"list":[1,2,3]}', ["$.list"]),
        ('{"list":[1,2,3]}', ["$"]),
        ('{"s":"text"}', ["$.s"]),
        ('[10,20]', ["$"]),
    ],
    "from_json": [
        ('{"amount": 42.5}', ['amount double']),
        ('{"count": 7}', ['count bigint']),
        ('{"region": "US"}', ['region string']),
        ('{"ok": true}', ['ok boolean']),
        ('{"a":1,"b":2}', ['a int']),
    ],
}


def main():
    out = []
    for fn, variants in sorted(CASES.items()):
        for owner, args in variants:
            out.append({"fn": fn, "owner": owner, "args": args})
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
