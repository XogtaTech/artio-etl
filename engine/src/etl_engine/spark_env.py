"""Environment discovery for locally started Spark sessions.

`spark-submit` finds a JDK and a Python worker interpreter on its own. A session
started from Python does not: it uses `JAVA_HOME` if exported, and launches
workers with whatever `python3` is first on `PATH`. On macOS that `python3` is
the system 3.9, which fails inside PySpark with a type-syntax error that looks
like a pipeline defect rather than an environment one.

Both failures are environment problems with the same fix, so it lives here and
is applied by every path that starts a session locally — the dry-run CLI and the
test session alike.

Nothing here runs in a cluster deployment, where the launcher already sets both.
"""

from __future__ import annotations

import glob
import os
import re
import subprocess
import sys
from typing import List, Optional

#: Where a JDK usually lives, in the order worth trying.
LINUX_JVM_GLOB = "/usr/lib/jvm/*"
HOMEBREW_JDK_GLOB = "/opt/homebrew/opt/openjdk*"
MACOS_JAVA_HOME = "/usr/libexec/java_home"

#: Java majors Spark 4.x runs on, in preference order.
#:
#: Newest-wins is the wrong rule here, and quietly so. Spark reaches into JDK
#: internals that later releases remove: on JDK 26 `spark.unsafe.Platform` fails
#: its class initialiser with `ClassNotFoundException: jdk.internal.ref.Cleaner`
#: before any pipeline code runs, so the stack trace names Spark and reads like
#: a defect in the engine rather than a JDK that is simply too new. A developer
#: machine acquires a newer JDK eventually — by upgrading, or by installing one
#: for something else — and preferring the highest number means that machine
#: stops working the day it does.
SUPPORTED_MAJORS = (21, 17)

#: `openjdk version "21.0.12"`, and the 8-era `"1.8.0_402"`.
_VERSION = re.compile(r"(\d+)(?:\.(\d+))?")

#: Where a JDK home keeps its `release` file, relative to the path we were
#: handed. Homebrew's `opt` prefix links `bin/java` but not `release`, so the
#: real home has to be reached through the bundle layout.
_RELEASE_PATHS = (
    "release",
    "libexec/openjdk.jdk/Contents/Home/release",
    "Contents/Home/release",
)


def _is_jdk(path: str) -> bool:
    return bool(path) and os.path.exists(os.path.join(path, "bin", "java"))


def _major(version: str) -> Optional[int]:
    """`21.0.12` -> 21, `1.8.0_402` -> 8."""
    match = _VERSION.search(version)
    if match is None:
        return None
    first = int(match.group(1))
    # Java 8 and earlier report `1.8`; the major is the second component.
    if first == 1 and match.group(2) is not None:
        return int(match.group(2))
    return first


def java_major(path: str) -> Optional[int]:
    """The Java major version of the JDK at `path`, or None when unreadable.

    The `release` file answers for free. Homebrew's `opt` prefix carries no
    `release`, so `java -version` is the fallback — a subprocess, but this runs
    once per session over a handful of candidates, next to a JVM start that
    costs seconds.
    """
    for relative in _RELEASE_PATHS:
        try:
            with open(os.path.join(path, relative), "r", encoding="utf-8") as handle:
                for line in handle:
                    if line.startswith("JAVA_VERSION="):
                        return _major(line.split("=", 1)[1].strip().strip('"'))
        except OSError:
            continue

    try:
        probe = subprocess.run(
            [os.path.join(path, "bin", "java"), "-version"],
            capture_output=True, text=True, timeout=30,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    # `java -version` writes to stderr, and has done for its whole life.
    for line in (probe.stderr or probe.stdout or "").splitlines():
        if "version" in line:
            quoted = line.split('"')
            if len(quoted) > 1:
                return _major(quoted[1])
    return None


def discover_java_home() -> str:
    """Return a JDK location, or an empty string when none is available.

    A JDK Spark supports is preferred over a newer one. When nothing installed
    is supported the first candidate is still returned rather than nothing, so
    this can only do better than the search it replaces — a machine that used to
    work still works, and one with a too-new JDK alongside a usable one now
    picks the usable one.
    """
    existing = os.environ.get("JAVA_HOME", "")
    if _is_jdk(existing):
        # An operator who exported it meant it, including when it names a
        # version this module would not have chosen.
        return existing

    candidates: List[str] = []
    if sys.platform == "darwin" and os.path.exists(MACOS_JAVA_HOME):
        try:
            found = subprocess.run(
                [MACOS_JAVA_HOME], capture_output=True, text=True, timeout=10
            )
            if found.returncode == 0:
                candidates.append(found.stdout.strip())
        except (OSError, subprocess.SubprocessError):
            pass
    candidates.extend(sorted(glob.glob(HOMEBREW_JDK_GLOB), reverse=True))
    candidates.extend(sorted(glob.glob(LINUX_JVM_GLOB), reverse=True))

    # Homebrew links `openjdk` and `openjdk@26` at the same install, so one JDK
    # can arrive twice; without this it would simply be probed twice.
    seen: set = set()
    installed: List[str] = []
    for candidate in candidates:
        if not _is_jdk(candidate):
            continue
        key = os.path.realpath(candidate)
        if key in seen:
            continue
        seen.add(key)
        installed.append(candidate)

    if not installed:
        return ""

    majors = {path: java_major(path) for path in installed}
    for major in SUPPORTED_MAJORS:
        for path in installed:
            if majors[path] == major:
                return path
    # Nothing supported is installed. Keep the previous answer rather than
    # inventing a new way to fail.
    return installed[0]


def configure_environment() -> str:
    """Set `JAVA_HOME` and the worker interpreter, returning the JDK used.

    Existing values win: an operator who exported them meant it.
    """
    java_home = discover_java_home()
    if java_home:
        os.environ["JAVA_HOME"] = java_home
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    return java_home
