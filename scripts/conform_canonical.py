"""The Spark side of the cross-engine comparison.

This mirrors internal/conform.Canonical, and the two are kept in step by
TestTheTwoCanonicalisersAgree, which reads the rules out of this file.

The rule is the same one stated there: exact types render exactly, and the one
type that is not exact carries the one tolerance. It is written down twice
because the comparison has two sides, and it is tested because two copies of a
rule are two chances to get it wrong.

What this replaced converted every number to a float and printed nine
significant digits:

    if isinstance(v, (int,)):
        return "%.9g" % float(v)
    ...
    f = float(v)          # a Decimal reached here
    return "%.9g" % f

A Python Decimal is neither bytes nor an int, so it fell through to that last
branch. Every decimal Spark produced was converted to a double before being
compared with the Go engine's exact one, which means the harness could not have
seen a decimal diverge — the one property the engine exists to guarantee.
"""

import math
from decimal import Decimal

# The significant-digit tolerance applied to approximate numbers, and to
# nothing else. Must equal conform.FloatDigits.
FLOAT_DIGITS = 9


def canonical_null(v):
    """Render a Spark value for comparison. Returns (text, is_null).

    Nullness is carried beside the text rather than in it, so that a null and
    an empty string stay distinguishable.
    """
    return canonical(v), v is None


def canonical(v):
    """Render a Spark value for comparison. Returns text."""
    if v is None:
        return ""

    # bool before int: in Python a bool *is* an int, and True would otherwise
    # render as "1".
    if isinstance(v, bool):
        return "true" if v else "false"

    if isinstance(v, int):
        # Exact. Python integers are arbitrary precision, so this is every
        # digit however many there are.
        return str(v)

    if isinstance(v, Decimal):
        # Exact, and at its own scale: Spark's decimal(10,2) holding 1.50
        # renders "1.50", which is what the Go side renders for the same type.
        # A scale difference is a real divergence and is reported as one.
        return format(v, "f")

    if isinstance(v, float):
        if math.isnan(v):
            return "NaN"
        if math.isinf(v):
            return ("Infinity" if v > 0 else "-Infinity")
        return "%.*g" % (FLOAT_DIGITS, v)

    if isinstance(v, (bytes, bytearray)):
        return v.decode("utf-8", "replace")

    # A struct (pyspark Row, a tuple that knows its field names) before the
    # plain tuple case below: name and value, in field order.
    if hasattr(v, "__fields__") and isinstance(v, tuple):
        return "{" + ",".join(
            "%s:%s" % (n, canonical(x)) for n, x in zip(v.__fields__, v)
        ) + "}"

    # A map, entries sorted: a map has no order to compare, and pyspark hands
    # it over as a dict in the JVM hash map's order rather than Spark's.
    if isinstance(v, dict):
        return "{" + ",".join(
            sorted("%s:%s" % (canonical(k), canonical(x)) for k, x in v.items())
        ) + "}"

    if isinstance(v, (list, tuple)):
        return "[" + ",".join(canonical(x) for x in v) + "]"

    # Dates and timestamps print the way the Go side formats them.
    if hasattr(v, "strftime"):
        if hasattr(v, "hour"):
            # Microseconds when there are any, trailing zeros trimmed: a
            # timestamp answer that differs in the sixth digit is a different
            # answer, and the whole-second form could not tell them apart.
            frac = ("." + ("%06d" % v.microsecond).rstrip("0")) if v.microsecond else ""
            return v.strftime("%Y-%m-%d %H:%M:%S") + frac
        return v.strftime("%Y-%m-%d")

    return str(v)


def normalise_type(t):
    """Render a Spark typeof() the way conform.TypeName renders a Go kind.

    Decimals compare on scale alone: a frame.Value carries the scale it holds
    and not the precision the column was declared with, so demanding that the
    two agree about precision would report a difference the Go side cannot
    even represent. That limit is stated rather than hidden — see
    conform.DecimalPrecisionIsNotCompared.
    """
    # Container types compare on their kind: a frame.Value holding a list does
    # not carry its declared element type, so array<string> is "array" here and
    # on the Go side. The elements themselves are compared in the value.
    for head in ("array<", "map<", "struct<"):
        if t.startswith(head):
            return head[:-1]
    if t.startswith("decimal(") and t.endswith(")"):
        _, scale = t[len("decimal("):-1].split(",")
        return "decimal(*,%s)" % scale.strip()
    return t
