"""Audited reader options per source kind and file format (blueprint §3.2).

Spark's readers accept a large, loosely documented option surface. Passing it
through unfiltered would let a pipeline set `sessionInitStatement` — arbitrary
SQL executed on the connection — or `inferSchema`, which makes a run's output
schema depend on the data it happened to see that day. Neither belongs in a
declarative pipeline, so options are an allowlist, and a rejected option says
why rather than being dropped silently.

Options the engine owns (`url`, `dbtable`, `query`, `path`, credentials) are
rejected too: a pipeline that could set them could redirect a read.

Nothing here imports Spark, so both the semantic validator and the readers use
the same table.
"""

from __future__ import annotations

from typing import Dict, Mapping, Optional, Tuple

from etl_engine.errors import ErrorCode, ValidationError, pointer
from etl_engine.models import DatabaseSource, FileFormat, FileSource, SourceKind, TableSource

#: JDBC/ODBC read options. Partitioning and fetch tuning only.
DATABASE_OPTIONS = frozenset({
    "fetchsize",
    "isolationLevel",
    "lowerBound",
    "numPartitions",
    "partitionColumn",
    "pushDownAggregate",
    "pushDownLimit",
    "pushDownPredicate",
    "queryTimeout",
    "upperBound",
})

#: File options that are safe for every format.
COMMON_FILE_OPTIONS = frozenset({
    "modifiedAfter",
    "modifiedBefore",
    "pathGlobFilter",
    "recursiveFileLookup",
})

FILE_OPTIONS: Mapping[FileFormat, frozenset] = {
    FileFormat.CSV: frozenset({
        "charset",
        "comment",
        "dateFormat",
        "delimiter",
        "emptyValue",
        "encoding",
        "escape",
        "header",
        "ignoreLeadingWhiteSpace",
        "ignoreTrailingWhiteSpace",
        "lineSep",
        "mode",
        "multiLine",
        "nanValue",
        "nullValue",
        "quote",
        "sep",
        "timestampFormat",
        "timestampNTZFormat",
    }),
    FileFormat.PARQUET: frozenset({"datetimeRebaseMode", "int96RebaseMode", "mergeSchema"}),
    FileFormat.ORC: frozenset({"mergeSchema"}),
    FileFormat.AVRO: frozenset({"avroSchema", "datetimeRebaseMode"}),
    # Mainframe formats are read through Cobrix (blueprint row 32). The curated
    # set covers record framing and code page, which are layout facts the
    # copybook cannot carry.
    FileFormat.EBCDIC: frozenset({
        "ebcdic_code_page",
        "is_rdw_big_endian",
        "rdw_adjustment",
        "record_format",
        "record_length",
        "string_trimming_policy",
    }),
    FileFormat.FIXED: frozenset({
        "encoding",
        "record_format",
        "record_length",
        "string_trimming_policy",
    }),
}

TABLE_OPTIONS: Mapping[SourceKind, frozenset] = {
    SourceKind.ICEBERG: frozenset({"as-of-timestamp", "branch", "snapshot-id", "tag"}),
    SourceKind.DELTA: frozenset({"timestampAsOf", "versionAsOf"}),
}

#: Options refused with a specific reason, so the message is actionable.
REFUSED: Mapping[str, str] = {
    "dbtable": "the engine derives it from the source mode",
    "driver": "the connection registry owns the driver",
    "inferSchema": "a run must be deterministic; declare columns on the block instead",
    "path": "the engine derives it from the source path",
    "prepareQuery": "it executes arbitrary SQL on the connection",
    "query": "the engine derives it from the source mode",
    "samplingRatio": "it makes the inferred schema depend on the data sampled",
    "sessionInitStatement": "it executes arbitrary SQL on the connection",
    "url": "the connection registry owns the URL",
    "user": "credentials come from the connection registry",
}


def allowed_options(source) -> frozenset:
    """The option names a source may set."""
    if isinstance(source, FileSource):
        return COMMON_FILE_OPTIONS | FILE_OPTIONS.get(source.format, frozenset())
    if isinstance(source, TableSource):
        return TABLE_OPTIONS.get(source.kind, frozenset())
    return DATABASE_OPTIONS


def describe_allowed(source) -> Tuple[str, ...]:
    return tuple(sorted(allowed_options(source)))


def option_errors(source, path: str = "") -> Tuple[ValidationError, ...]:
    """Report every option the source sets that is not on its allowlist.

    `path` is the pointer to the *source* object; the option key is appended.
    """
    permitted = allowed_options(source)
    errors = []
    for key in sorted(getattr(source, "options", {}) or {}):
        if key in permitted:
            continue
        reason = REFUSED.get(key)
        message = (
            "Reader option {!r} is not allowed because {}.".format(key, reason)
            if reason
            else "Reader option {!r} is not in the audited set for this source.".format(key)
        )
        errors.append(ValidationError(
            ErrorCode.UNSUPPORTED_READER_OPTION,
            path + pointer("options", key),
            message,
            {"option": key, "allowed": list(describe_allowed(source))},
        ))
    return tuple(errors)


#: Options that only mean anything for variable-length records. A record
#: descriptor word exists in V and VB framing and nowhere else, so setting one
#: against fixed-length records describes something that is not there.
RDW_OPTIONS = frozenset({"is_rdw_big_endian", "rdw_adjustment"})

#: Record formats that carry a record descriptor word.
VARIABLE_RECORD_FORMATS = frozenset({"V", "VB"})


def combination_errors(source, path: str = "") -> Tuple[ValidationError, ...]:
    """Options that are individually allowed but contradict each other.

    Cobrix rejects these itself — `pedantic` is on — but as
    "Redundant or unrecognized option(s)", which sends an author looking for a
    typo in a name that is spelled correctly. Reporting it here says what is
    actually wrong, and says it during validation rather than at the read.
    """
    options = dict(getattr(source, "options", {}) or {})
    if not options:
        return ()

    record_format = str(options.get("record_format", "")).upper()
    errors = []
    for key in sorted(RDW_OPTIONS & set(options)):
        if record_format not in VARIABLE_RECORD_FORMATS:
            errors.append(ValidationError(
                ErrorCode.UNSUPPORTED_READER_OPTION,
                path + pointer("options", key),
                "Option {!r} describes a record descriptor word, which only "
                "exists when record_format is V or VB; this block reads {!r}.".format(
                    key, record_format or "F"
                ),
                {"option": key, "recordFormat": record_format or "F"},
            ))
    return tuple(errors)


def block_option_errors(block, index: int) -> Tuple[ValidationError, ...]:
    """Option errors for one block, pointed at its position in the document."""
    path = pointer("pipeline", "blocks", index, "source")
    return option_errors(block.source, path) + combination_errors(block.source, path)


def render_options(source) -> Dict[str, str]:
    """Normalise option values to the strings Spark's reader expects.

    JSON booleans become `true`/`false` rather than Python's `True`/`False`,
    which Spark would not recognise.
    """
    rendered: Dict[str, str] = {}
    for key, value in sorted((getattr(source, "options", {}) or {}).items()):
        rendered[key] = _as_option_text(value)
    return rendered


def _as_option_text(value) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float) and value.is_integer():
        # 5000.0 would confuse an integer-valued option such as fetchsize.
        return str(int(value))
    return str(value)


def format_of(source) -> Optional[str]:
    if isinstance(source, FileSource):
        return str(source.format)
    if isinstance(source, DatabaseSource):
        return str(source.kind)
    if isinstance(source, TableSource):
        return str(source.kind)
    return None
