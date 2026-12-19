"""Contract versions, compared as numbers.

A document claims the lowest version its contents need (schemas/README.md). The
ladder, which the shared schema states:

    1.1 quality         1.2 when            1.3 passthrough join
    1.4 groupBy         1.5 iceberg/delta   1.6 scd2 deletedFlag + deletes
    1.7 aggregate args, DISTINCT, block limit and generator
    1.8 target guarantees   1.9 cdc source   1.10 target maintenance
    1.11 block preserveOrder   1.12 column reveal   1.13 target deliver (Go engine only)

Versions are `major.minor` with a numeric minor, so `1.11` is newer than `1.10`, which is newer than `1.9`.
A string comparison gets that backwards ("1.10" < "1.9"), which is the bug the
Go engine fixed in `versionBefore`; this is the same rule in the same words.
"""

from __future__ import annotations

from typing import Optional, Tuple

#: Every version this engine reads. Reading is not running: what a version
#: unlocks and this engine cannot do is refused by name (see semantic.py).
SUPPORTED_VERSIONS = tuple("1.{}".format(minor) for minor in range(0, 14))


def parse_version(version: str) -> Optional[Tuple[int, int]]:
    major, dot, minor = str(version).partition(".")
    if not dot or not major.isdigit() or not minor.isdigit():
        return None
    return int(major), int(minor)


def version_before(version: str, minimum: str) -> bool:
    """True when `version` is older than `minimum`. Both must parse."""
    left, right = parse_version(version), parse_version(minimum)
    if left is None or right is None:
        # Unparseable input never claims to be new enough.
        return True
    return left < right


def is_supported(version: str) -> bool:
    return version in SUPPORTED_VERSIONS
