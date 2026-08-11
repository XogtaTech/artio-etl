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
}


def main():
    out = []
    for fn, variants in sorted(CASES.items()):
        for owner, args in variants:
            out.append({"fn": fn, "owner": owner, "args": args})
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
