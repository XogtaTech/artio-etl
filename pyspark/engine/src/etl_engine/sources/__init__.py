"""Source readers and the dispatch registry that selects one.

`build_source_registry` is the composition point: it is the only place that
knows which reader handles which `(kind, format)`, so a caller assembling a run
does not repeat that mapping and cannot get it half right. Dispatch stays
closed — a combination with no registered reader is a typed error, never a
fallback.
"""

from typing import Any, Mapping, Optional

from etl_engine.parameters import TypedValue
from etl_engine.sources.base import SourceReaderRegistry
from etl_engine.sources.connections import (
    Connection,
    ConnectionResolver,
    MappingConnectionResolver,
    parse_connections,
)


def build_source_registry(
    spark: Any,
    connections: ConnectionResolver,
    parameters: Optional[Mapping[str, TypedValue]] = None,
) -> SourceReaderRegistry:
    """Register every reader the engine implements today."""
    from etl_engine.sources.cobrix import MAINFRAME_FORMATS, CobrixSourceReader
    from etl_engine.sources.files import NATIVE_FORMATS, FileSourceReader
    from etl_engine.sources.jdbc import JdbcSourceReader
    from etl_engine.sources.tables import TableSourceReader

    registry = SourceReaderRegistry()
    registry.register_database(JdbcSourceReader(spark, connections, parameters))
    registry.register_table(TableSourceReader(spark))
    registry.register_file(FileSourceReader(spark, connections, parameters), NATIVE_FORMATS)
    # Cobrix reads the mainframe formats Spark has no native reader for; it
    # needs its jar on the classpath, which the session builder supplies.
    registry.register_file(CobrixSourceReader(spark, connections, parameters), MAINFRAME_FORMATS)
    return registry


__all__ = [
    "Connection",
    "ConnectionResolver",
    "MappingConnectionResolver",
    "SourceReaderRegistry",
    "build_source_registry",
    "parse_connections",
]
