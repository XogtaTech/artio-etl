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
import subprocess
import sys
from typing import List

#: Where a JDK usually lives, in the order worth trying.
LINUX_JVM_GLOB = "/usr/lib/jvm/*"
HOMEBREW_JDK_GLOB = "/opt/homebrew/opt/openjdk*"
MACOS_JAVA_HOME = "/usr/libexec/java_home"


def _is_jdk(path: str) -> bool:
    return bool(path) and os.path.exists(os.path.join(path, "bin", "java"))


def discover_java_home() -> str:
    """Return a JDK location, or an empty string when none is available."""
    existing = os.environ.get("JAVA_HOME", "")
    if _is_jdk(existing):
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

    for candidate in candidates:
        if _is_jdk(candidate):
            return candidate
    return ""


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
