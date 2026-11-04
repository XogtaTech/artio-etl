"""Draft overlay candidates from the Spark catalog.

Curating ~150 signatures by hand is slow and error-prone; auto-exposing the
catalog is unsafe and gives the UI nothing to render. This module takes the
middle path: it parses Spark's own signature strings into draft entries for
human review. Nothing here writes the overlay — a draft is a proposal.

Spark documents each function as `name(arg1, arg2[, arg3]) - prose`, which gives
argument names, optionality (brackets) and variadicity (`...`). It does not give
argument types, so those are inferred by name and must be confirmed; the
companion verifier executes every candidate against a real session.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from etl_engine.registry.generate import CatalogFunction, disabled_reason, normalise

SIGNATURE = re.compile(r"^\s*(?P<name>[a-z0-9_]+)\s*\((?P<args>.*?)\)\s*-\s*(?P<prose>.*)$", re.DOTALL)

# Argument-name conventions Spark uses consistently enough to infer from.
NAME_TYPES: Sequence[Tuple[Tuple[str, ...], List[str]]] = (
    (("fmt", "format", "pattern", "regexp", "regex", "sep", "delim", "pad", "trimstr", "charset", "unit", "field"), ["string"]),
    (("pos", "position", "len", "length", "idx", "index", "num", "count", "n", "scale", "precision", "days", "months", "years", "bits", "seed", "start", "stop", "step"), ["integer"]),
    (("expr", "value", "val", "default", "replace", "rep", "str", "input", "x", "y"), ["string", "integer", "number", "boolean", "null"]),
)

GROUP_KEYWORDS: Sequence[Tuple[Tuple[str, ...], str]] = (
    (("date", "timestamp", "day", "month", "year", "hour", "minute", "second", "week", "quarter", "unix", "epoch"), "datetime"),
    (("json",), "json"),
    (("array", "element", "sequence", "slice", "sort_array", "flatten"), "array"),
    (("map",), "map"),
    (("bit", "shift"), "bitwise"),
    (("md5", "sha", "crc32", "hash", "xxhash"), "hash"),
    (("url", "parse_url"), "url"),
    (("abs", "round", "ceil", "floor", "sqrt", "exp", "ln", "log", "pow", "sign", "cbrt", "sin", "cos", "tan", "atan", "asin", "acos", "degrees", "radians", "hypot", "factorial", "pmod", "width_bucket"), "math"),
    (("coalesce", "nullif", "nvl", "greatest", "least", "if", "ifnull", "isnull", "isnotnull", "nanvl"), "conditional"),
    (("str", "substring", "concat", "trim", "pad", "upper", "lower", "initcap", "reverse", "replace", "split", "translate", "ascii", "chr", "encode", "decode", "base64", "format_string", "printf", "repeat", "space", "locate", "instr", "levenshtein", "soundex", "overlay", "regexp", "rlike", "like", "startswith", "endswith", "contains", "left", "right", "btrim", "char_length", "character_length", "octet_length", "elt", "find_in_set", "sentences", "mask", "to_char", "to_varchar", "collate", "collation", "luhn_check", "is_valid_utf8", "validate_utf8", "try_validate_utf8", "make_valid_utf8"), "string"),
)


@dataclass(frozen=True)
class Candidate:
    """A drafted overlay entry plus everything a reviewer needs to judge it."""

    name: str
    group: str
    description: str
    arguments: List[Dict[str, object]] = field(default_factory=list)
    owning_argument: str = ""
    signature: str = ""


@dataclass(frozen=True)
class Rejection:
    name: str
    reason: str
    detail: str = ""


def parse_signature(description: str) -> Optional[Tuple[str, List[Tuple[str, bool, bool]], str]]:
    """Return (name, [(argument, optional, variadic)], prose) from a usage string."""
    match = SIGNATURE.match(normalise(description))
    if not match:
        return None
    raw = match.group("args")
    arguments: List[Tuple[str, bool, bool]] = []
    depth = 0
    optional = False
    token = ""

    def flush() -> None:
        cleaned = token.strip().strip("`")
        if not cleaned:
            return
        variadic = cleaned == "..." or cleaned.endswith("...")
        cleaned = cleaned.rstrip(".").strip()
        if not cleaned:
            # A bare "..." repeats the previous argument.
            if arguments:
                previous = arguments[-1]
                arguments[-1] = (previous[0], previous[1], True)
            return
        arguments.append((cleaned, optional, variadic))

    for character in raw:
        if character == "[":
            flush()
            token = ""
            optional = True
            depth += 1
        elif character == "]":
            flush()
            token = ""
            depth -= 1
            if depth <= 0:
                depth = 0
        elif character == "," and depth <= 1:
            flush()
            token = ""
        else:
            token += character
    flush()

    return match.group("name"), arguments, match.group("prose").strip()


def infer_types(argument: str) -> List[str]:
    lowered = argument.lower()
    for needles, types in NAME_TYPES:
        if lowered in needles:
            return list(types)
    for needles, types in NAME_TYPES:
        if any(needle in lowered for needle in needles):
            return list(types)
    return ["string", "integer", "number", "boolean", "null"]


def infer_group(name: str) -> str:
    for needles, group in GROUP_KEYWORDS:
        if any(needle in name for needle in needles):
            return group
    return "misc"


def draft(
    catalog: Sequence[CatalogFunction],
    already_curated: Mapping[str, object] = (),
) -> Tuple[List[Candidate], List[Rejection]]:
    """Propose overlay entries, and say why every other function was left out."""
    candidates: List[Candidate] = []
    rejections: List[Rejection] = []
    curated = set(already_curated or ())

    for function in sorted(catalog, key=lambda item: item.name):
        if function.name in curated:
            rejections.append(Rejection(function.name, "already curated"))
            continue

        unsafe = disabled_reason(function)
        if unsafe is not None:
            rejections.append(Rejection(function.name, unsafe))
            continue

        parsed = parse_signature(function.description)
        if parsed is None:
            rejections.append(Rejection(function.name, "unparsable signature", function.description[:80]))
            continue

        signature_name, arguments, prose = parsed
        if signature_name != function.name:
            # Aliases and operators (`!`, `%`) document themselves under another
            # name; exposing them under this one would mislead authors.
            rejections.append(Rejection(function.name, "signature names a different function", signature_name))
            continue
        if not arguments:
            rejections.append(Rejection(function.name, "no owning column"))
            continue

        owning, owning_optional, owning_variadic = arguments[0]
        if owning_optional or owning_variadic:
            rejections.append(Rejection(function.name, "owning column is optional or variadic", owning))
            continue

        drafted = [
            {
                "name": _identifier(name),
                "kind": "literal",
                "types": infer_types(name),
                "required": not optional,
                **({"variadic": True} if variadic else {}),
            }
            for name, optional, variadic in arguments[1:]
        ]
        candidates.append(
            Candidate(
                name=function.name,
                group=infer_group(function.name),
                description=prose if prose.endswith(".") else prose + ".",
                arguments=drafted,
                owning_argument=owning,
                signature=normalise(function.description).split(" - ")[0],
            )
        )

    return candidates, rejections


def _identifier(argument: str) -> str:
    cleaned = re.sub(r"[^a-z0-9_]", "_", argument.lower()).strip("_")
    if not cleaned or cleaned[0].isdigit():
        cleaned = "arg_" + cleaned
    return cleaned
