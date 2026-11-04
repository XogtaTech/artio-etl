"""Mainframe file reader through Cobrix (blueprint row 32).

EBCDIC and fixed-width files carry no schema; a copybook does. The fetcher reads
that copybook at the run's pinned commit and hands it over as bytes, so the
layout a run uses is the layout that was committed with the pipeline — not
whatever the mainframe team dropped on a share afterwards.

Cobrix takes the copybook as *text* (`copybook_contents`), which is what makes
that possible: nothing has to write a temporary file, and the reader never
touches a path the pipeline did not declare.

Two decisions worth stating:

* **`fixed` is read with the same reader as `ebcdic`,** with `encoding: ascii`.
  A fixed-width ASCII file is a copybook-described record layout with a
  different code page; giving it a second reader would double the surface with
  no behavioural difference.
* **`pedantic` is on.** Cobrix ignores unrecognised options by default, which
  would let a misspelled `record_format` silently read the file the wrong way.
"""

from __future__ import annotations

from typing import Any, Dict, Mapping, Optional

from etl_engine.errors import (
    ErrorCode,
    ResolutionError,
    RuntimeExecutionError,
    SemanticValidationError,
    ValidationError,
    pointer,
)
from etl_engine.models import BlockSpec, FileFormat, FileSource
from etl_engine.parameters import TypedValue
from etl_engine.sources.base import ArtifactMap
from etl_engine.sources.connections import Connection, ConnectionResolver
from etl_engine.sources.files import resolve_location
from etl_engine.sources.options import combination_errors, option_errors, render_options

COBOL_FORMAT = "cobol"

#: Formats this reader owns.
MAINFRAME_FORMATS = (FileFormat.EBCDIC, FileFormat.FIXED)

#: Code page per format. EBCDIC files need one; fixed-width ASCII does not.
DEFAULT_ENCODING = {FileFormat.EBCDIC: "ebcdic", FileFormat.FIXED: "ascii"}

#: Fixed-length records unless the layout says otherwise. Cobrix's own default
#: differs by version, and a run's record framing must not depend on that.
DEFAULT_RECORD_FORMAT = "F"

#: Record formats carrying a record descriptor word.
VARIABLE_RECORD_FORMATS = frozenset({"V", "VB"})

#: z/OS is big-endian, so an RDW written by a mainframe and transferred without
#: conversion is big-endian. Cobrix defaults the other way, and reading a
#: variable-length file with the wrong endianness does not fail — it misreads
#: each length and silently returns the wrong number of records. Measured
#: against a two-record file, Cobrix's default returned one row. Silent row loss
#: is the worst outcome available, so the engine states the convention and lets
#: an author override it for a byte-swapped transfer.
DEFAULT_RDW_BIG_ENDIAN = "true"


def build_read_options(
    source: FileSource,
    copybook: str,
    path: str = "",
) -> Dict[str, str]:
    """The options Cobrix receives, decided before Spark is involved."""
    errors = list(option_errors(source, path)) + list(combination_errors(source, path))
    if errors:
        raise SemanticValidationError(errors)

    options: Dict[str, str] = {
        "copybook_contents": copybook,
        "encoding": DEFAULT_ENCODING[source.format],
        "record_format": DEFAULT_RECORD_FORMAT,
        # Fail on an option Cobrix does not recognise rather than ignoring it:
        # a misspelled record_format would otherwise read the file wrongly and
        # succeed.
        "pedantic": "true",
    }
    # The audited per-format options (sources/options.py) are Cobrix's own
    # names, so an allowed option overrides the default directly.
    options.update(render_options(source))

    # Only for variable-length framing: with fixed-length records the option is
    # meaningless, and `pedantic` rejects it as redundant.
    if str(options["record_format"]).upper() in VARIABLE_RECORD_FORMATS:
        options.setdefault("is_rdw_big_endian", DEFAULT_RDW_BIG_ENDIAN)
    return options


def decode_copybook(payload: bytes, ref: str) -> str:
    """Copybooks are plain text; a decode failure means the wrong artifact."""
    for encoding in ("utf-8", "cp1252"):
        try:
            return payload.decode(encoding)
        except UnicodeDecodeError:
            continue
    raise ResolutionError([
        ValidationError(
            ErrorCode.SOURCE_SCHEMA_MISMATCH,
            pointer("pipeline", "blocks"),
            "Layout {!r} is not readable as text; a copybook is source, not data.".format(ref),
            {"ref": ref},
        )
    ])


class CobrixSourceReader:
    """Reads EBCDIC and fixed-width files through their copybook."""

    def __init__(
        self,
        spark: Any,
        connections: ConnectionResolver,
        parameters: Optional[Mapping[str, TypedValue]] = None,
    ) -> None:
        self._spark = spark
        self._connections = connections
        self._parameters = dict(parameters or {})

    def read(self, block: BlockSpec, artifacts: ArtifactMap) -> Any:
        source = block.source
        if not isinstance(source, FileSource) or source.format not in MAINFRAME_FORMATS:
            raise TypeError(
                "CobrixSourceReader received {}".format(
                    getattr(source, "format", type(source).__name__)
                )
            )

        ref = source.layout.ref if source.layout else None
        if not ref:
            # The schema requires a layout ref for these formats; this is the
            # backstop for a reader reached without validation.
            raise ResolutionError([
                ValidationError(
                    ErrorCode.SOURCE_SCHEMA_MISMATCH,
                    pointer("pipeline", "blocks"),
                    "{} needs a layout ref; without a copybook the file has no schema.".format(
                        str(source.format)
                    ),
                    {"format": str(source.format), "dataframe": block.name},
                )
            ])

        copybook = decode_copybook(_artifact(artifacts, ref, block.name), ref)
        connection = self._connections.resolve(source.connection)
        location = resolve_location(source, connection, self._parameters)
        options = build_read_options(source, copybook)

        try:
            return self._spark.read.format(COBOL_FORMAT).options(**options).load(location)
        except Exception as failure:  # noqa: BLE001 - re-raised as a typed error
            raise RuntimeExecutionError([
                ValidationError(
                    ErrorCode.CONNECTION_UNAVAILABLE,
                    pointer("pipeline", "blocks"),
                    "Reading {!r} through Cobrix failed: {}".format(
                        block.name, str(failure).splitlines()[0][:400]
                    ),
                    {"dataframe": block.name, "format": str(source.format), "layout": ref},
                )
            ]) from failure


def _artifact(artifacts: ArtifactMap, ref: str, dataframe: str) -> bytes:
    try:
        return artifacts[ref]
    except KeyError:
        raise ResolutionError([
            ValidationError(
                ErrorCode.SOURCE_SCHEMA_MISMATCH,
                pointer("pipeline", "blocks"),
                "Layout {!r} was not fetched with the pipeline.".format(ref),
                {"ref": ref, "dataframe": dataframe},
            )
        ]) from None


def register(registry, reader: CobrixSourceReader) -> None:
    registry.register_file(reader, MAINFRAME_FORMATS)


def connection_for(source: FileSource, connections: ConnectionResolver) -> Connection:
    """Exposed for callers that need the resolved landing zone without a read."""
    return connections.resolve(source.connection)
