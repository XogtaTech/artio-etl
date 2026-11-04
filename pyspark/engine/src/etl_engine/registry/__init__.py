"""Transform registry generation.

The Spark catalog discovers candidates; `schemas/transform-registry.overlay.json`
is the allowlist. Nothing is exposed to pipeline authors unless it appears in
both.
"""

from etl_engine.registry.generate import (
    CatalogFunction,
    RegistryGenerationError,
    build_registry,
    render,
)

__all__ = [
    "CatalogFunction",
    "RegistryGenerationError",
    "build_registry",
    "render",
]
