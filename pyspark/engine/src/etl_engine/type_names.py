"""Spark type names written in a contract, and the parameters they may carry.

A type name is pasted into Spark DDL or handed to ``Column.cast``, so it is
restricted to a plain named type with optional numeric parameters, and the
parameters are range-checked here, where the error can name the contract field,
instead of leaving a ``DECIMAL(4294967306,2)`` to Spark's parser.
"""

from __future__ import annotations

import re
from typing import Optional

#: `string`, `decimal(12,2)`: a plain named type with optional numeric parameters.
SAFE_TYPE = re.compile(r"^[A-Za-z][A-Za-z0-9_]*(\s*\(\s*\d+\s*(,\s*\d+\s*)?\))?$")

_PARAMETERS = re.compile(r"^([A-Za-z][A-Za-z0-9_]*)\s*(?:\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\))?$")

#: Spark's DecimalType.MAX_PRECISION.
MAX_DECIMAL_PRECISION = 38
#: CHAR(n) and VARCHAR(n) lengths are a Java int in Spark.
MAX_CHAR_LENGTH = 2**31 - 1

_DECIMAL = frozenset({"decimal", "dec", "numeric"})
_LENGTH = frozenset({"char", "varchar", "character"})


def type_parameter_error(text: str) -> Optional[str]:
    """Why the parameters of a SAFE_TYPE name are out of range, or None."""
    match = _PARAMETERS.match(text.strip())
    if match is None or match.group(2) is None:
        return None
    name = match.group(1).lower()
    first = int(match.group(2))
    second = None if match.group(3) is None else int(match.group(3))
    if name in _DECIMAL:
        scale = 0 if second is None else second
        if not 1 <= first <= MAX_DECIMAL_PRECISION:
            return "DECIMAL precision {} is out of range; it must be between 1 and {}.".format(
                first, MAX_DECIMAL_PRECISION)
        if scale > first:
            return "DECIMAL scale {} is out of range; it must be between 0 and the precision {}.".format(
                scale, first)
        return None
    if name in _LENGTH:
        if second is not None:
            return "{} takes one length, not two.".format(name.upper())
        if first > MAX_CHAR_LENGTH:
            return "{} length {} is out of range; it must be at most {}.".format(
                name.upper(), first, MAX_CHAR_LENGTH)
        return None
    return "{} takes no parameters.".format(name.upper())
