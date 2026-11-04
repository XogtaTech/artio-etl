"""Source reader protocol and dispatch (blueprint row 15, §8).

Dispatch is table-driven and closed: a `(kind, format)` combination that has no
registered reader is a typed error, never a fallback. A silent fallback would
read an EBCDIC file as text and produce a dataframe full of mojibake rather than
failing, which is the worst outcome available.

Nothing here imports Spark. Readers are supplied by the caller, so dispatch,
schema verification and the unsupported-combination path are all testable with
fakes — the same reason the planner has no Spark imports.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Iterable, Mapping, Optional, Protocol, Sequence, Tuple

from etl_engine.errors import (
    ErrorCode,
    ResolutionError,
    SemanticValidationError,
    ValidationError,
    pointer,
)
from etl_engine.models import BlockSpec, DatabaseSource, FileFormat, FileSource, SourceKind, TableSource

#: Layout artifacts fetched at the pinned commit, keyed by repository path.
ArtifactMap = Mapping[str, bytes]

DATABASE_KINDS = frozenset({SourceKind.JDBC, SourceKind.ODBC})
TABLE_KINDS = frozenset({SourceKind.ICEBERG, SourceKind.DELTA})

#: Formats whose schema is carried by the data itself.
SELF_DESCRIBING = frozenset({FileFormat.AVRO, FileFormat.PARQUET, FileFormat.ORC})


class SourceReader(Protocol):
    def read(self, block: BlockSpec, artifacts: ArtifactMap) -> Any:
        ...


@dataclass(frozen=True)
class ReaderKey:
    """What a reader handles: a source kind and, for files, a format."""

    kind: SourceKind
    format: Optional[FileFormat] = None

    def __str__(self) -> str:
        return str(self.kind) if self.format is None else "{}/{}".format(self.kind, self.format)


def reader_key(block: BlockSpec) -> ReaderKey:
    source = block.source
    if isinstance(source, FileSource):
        return ReaderKey(source.kind, source.format)
    return ReaderKey(source.kind)


class SourceReaderRegistry:
    """Maps a source to the reader that handles it."""

    def __init__(self) -> None:
        self._readers: Dict[ReaderKey, SourceReader] = {}

    def register(self, key: ReaderKey, reader: SourceReader) -> None:
        if key in self._readers:
            raise ValueError("a reader is already registered for {}".format(key))
        self._readers[key] = reader

    def register_database(self, reader: SourceReader, kinds: Iterable[SourceKind] = DATABASE_KINDS) -> None:
        for kind in kinds:
            self.register(ReaderKey(kind), reader)

    def register_file(self, reader: SourceReader, formats: Iterable[FileFormat]) -> None:
        for file_format in formats:
            self.register(ReaderKey(SourceKind.FILE, file_format), reader)

    def register_table(self, reader: SourceReader, kinds: Iterable[SourceKind] = TABLE_KINDS) -> None:
        for kind in kinds:
            self.register(ReaderKey(kind), reader)

    def supports(self, block: BlockSpec) -> bool:
        return reader_key(block) in self._readers

    @property
    def supported(self) -> Tuple[str, ...]:
        return tuple(sorted(str(key) for key in self._readers))

    def resolve(self, block: BlockSpec, index: int = 0) -> SourceReader:
        """Return the reader for a block, or raise an unsupported-combination error."""
        key = reader_key(block)
        reader = self._readers.get(key)
        if reader is None:
            raise SemanticValidationError([
                ValidationError(
                    ErrorCode.UNSUPPORTED_SOURCE_COMBINATION,
                    pointer("pipeline", "blocks", index, "source"),
                    "No reader is registered for {}.".format(key),
                    {"source": str(key), "supported": list(self.supported)},
                )
            ])
        return reader

    def read(self, block: BlockSpec, artifacts: ArtifactMap, index: int = 0) -> Any:
        reader = self.resolve(block, index)
        require_artifacts(block, artifacts, index)
        return reader.read(block, artifacts)


def required_artifact(block: BlockSpec) -> Optional[str]:
    """The layout artifact a block needs, if any."""
    source = block.source
    if isinstance(source, FileSource) and source.layout is not None:
        return source.layout.ref
    return None


def require_artifacts(block: BlockSpec, artifacts: ArtifactMap, index: int = 0) -> None:
    """A declared layout must have been fetched at the pinned commit.

    Reading an EBCDIC file without its copybook is not recoverable, so this is a
    failure before the adapter is called rather than an exception from inside it.
    """
    ref = required_artifact(block)
    if ref is None:
        return
    if ref not in artifacts:
        raise ResolutionError([
            ValidationError(
                ErrorCode.SOURCE_SCHEMA_MISMATCH,
                pointer("pipeline", "blocks", index, "source", "layout", "ref"),
                "Layout {!r} was not fetched with the pipeline.".format(ref),
                {"ref": ref},
            )
        ])


def verify_discovered_schema(
    block: BlockSpec,
    discovered: Sequence[str],
    index: int = 0,
) -> None:
    """Check that every declared column exists in what the adapter returned.

    Extra discovered columns are fine — a block projects what it declares. A
    *missing* one means the pipeline and the source have drifted apart, and
    continuing would fail later with a less useful message.
    """
    if not block.columns:
        return
    available = set(discovered)
    errors = []
    for position, column in enumerate(block.columns):
        if column.name not in available:
            errors.append(ValidationError(
                ErrorCode.COLUMN_NOT_FOUND,
                pointer("pipeline", "blocks", index, "columns", position, "name"),
                "Column {!r} is declared but was not found in {!r}.".format(column.name, block.name),
                {"column": column.name, "dataframe": block.name},
            ))
    if errors:
        raise ResolutionError(errors)


def describe_source(block: BlockSpec) -> str:
    """A short, secret-free description for logs and manifests."""
    source = block.source
    if isinstance(source, DatabaseSource):
        # The connection name and SQL are deliberately omitted.
        return "{} ({})".format(source.kind, source.mode)
    if isinstance(source, FileSource):
        return "file ({})".format(source.format)
    if isinstance(source, TableSource):
        return "{} table".format(source.kind)
    return "unknown"
