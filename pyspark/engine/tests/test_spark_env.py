"""JDK selection for locally started sessions.

The bug this file pins: discovery preferred the newest JDK, and Spark does not
run on the newest JDK. On JDK 26 `spark.unsafe.Platform` fails its class
initialiser looking for `jdk.internal.ref.Cleaner`, which JDK 26 removed — so a
machine with 21 *and* 26 installed picked 26 and every local run died with a
stack trace naming Spark. Preferring a supported major is the fix, and the
comparison that matters is asserted directly: both installed, the supported one
chosen.

The JDKs here are directory shapes, not real installs. `discover_java_home`
needs `bin/java` to exist and a `release` file to read, and neither has to run.
"""

from pathlib import Path

import pytest

from etl_engine import spark_env
from etl_engine.spark_env import (
    SUPPORTED_MAJORS,
    _major,
    configure_environment,
    discover_java_home,
    java_major,
)


def make_jdk(root: Path, name: str, version: str) -> Path:
    """A directory that looks like a JDK home of `version`."""
    home = root / name
    (home / "bin").mkdir(parents=True)
    (home / "bin" / "java").write_text("#!/bin/sh\n")
    (home / "release").write_text('JAVA_VERSION="{}"\n'.format(version))
    return home


@pytest.fixture
def only_these(monkeypatch, tmp_path):
    """Point discovery at `tmp_path` and nowhere else."""
    def install(*jdks):
        monkeypatch.setattr(spark_env, "HOMEBREW_JDK_GLOB", str(tmp_path / "*"))
        monkeypatch.setattr(spark_env, "LINUX_JVM_GLOB", str(tmp_path / "nothing" / "*"))
        # The macOS helper would otherwise contribute a real JDK to the list.
        monkeypatch.setattr(spark_env, "MACOS_JAVA_HOME", str(tmp_path / "absent"))
        monkeypatch.delenv("JAVA_HOME", raising=False)
        return jdks

    return install


# --- version reading --------------------------------------------------------

@pytest.mark.parametrize(
    "version,expected",
    [
        ("21.0.12", 21),
        ("17.0.9", 17),
        ("26.0.2", 26),
        # Java 8 and earlier report `1.8`, where the major is the *second* part.
        ("1.8.0_402", 8),
        ("11", 11),
        ("", None),
        ("not-a-version", None),
    ],
)
def test_major_version_is_read_from_a_version_string(version, expected) -> None:
    assert _major(version) == expected


def test_major_version_is_read_from_the_release_file(tmp_path) -> None:
    home = make_jdk(tmp_path, "jdk21", "21.0.12")
    assert java_major(str(home)) == 21


def test_an_unreadable_jdk_reports_no_version(tmp_path) -> None:
    """Neither a `release` file nor a runnable `java` — but no exception."""
    home = tmp_path / "empty"
    (home / "bin").mkdir(parents=True)
    (home / "bin" / "java").write_text("")
    assert java_major(str(home)) is None


# --- selection --------------------------------------------------------------

def test_a_supported_jdk_beats_a_newer_one(only_these, tmp_path) -> None:
    """The bug, stated as a test: 26 sorts first and must not be chosen."""
    only_these()
    make_jdk(tmp_path, "openjdk@26", "26.0.2")
    supported = make_jdk(tmp_path, "openjdk@21", "21.0.12")

    assert discover_java_home() == str(supported)


def test_the_preference_order_is_honoured(only_these, tmp_path) -> None:
    only_these()
    make_jdk(tmp_path, "openjdk@17", "17.0.9")
    preferred = make_jdk(tmp_path, "openjdk@21", "21.0.12")

    assert SUPPORTED_MAJORS[0] == 21
    assert discover_java_home() == str(preferred)


def test_an_unsupported_jdk_is_still_returned_when_it_is_all_there_is(
    only_these, tmp_path
) -> None:
    """No new way to fail: a machine that used to start Spark still tries.

    Returning nothing here would turn a JVM error into "no JDK installed",
    which is a worse answer on a machine that has one.
    """
    only_these()
    make_jdk(tmp_path, "openjdk@26", "26.0.2")

    assert discover_java_home() == str(tmp_path / "openjdk@26")


def test_no_jdk_at_all_reports_nothing(only_these) -> None:
    only_these()
    assert discover_java_home() == ""


def test_a_directory_without_java_is_not_a_jdk(only_these, tmp_path) -> None:
    only_these()
    (tmp_path / "openjdk@21").mkdir()  # no bin/java
    assert discover_java_home() == ""


def test_one_install_linked_twice_is_considered_once(only_these, tmp_path) -> None:
    """Homebrew links `openjdk` and `openjdk@26` at the same install."""
    real = make_jdk(tmp_path, "openjdk@26", "26.0.2")
    (tmp_path / "openjdk").symlink_to(real)
    only_these()
    supported = make_jdk(tmp_path, "openjdk@21", "21.0.12")

    assert discover_java_home() == str(supported)


def test_an_exported_java_home_wins(only_these, tmp_path, monkeypatch) -> None:
    """An operator who exported it meant it, even at a version we would not pick."""
    only_these()
    make_jdk(tmp_path, "openjdk@21", "21.0.12")
    chosen = make_jdk(tmp_path, "elsewhere", "26.0.2")
    monkeypatch.setenv("JAVA_HOME", str(chosen))

    assert discover_java_home() == str(chosen)


def test_an_exported_java_home_that_is_not_a_jdk_is_ignored(
    only_these, tmp_path, monkeypatch
) -> None:
    only_these()
    supported = make_jdk(tmp_path, "openjdk@21", "21.0.12")
    monkeypatch.setenv("JAVA_HOME", str(tmp_path / "does-not-exist"))

    assert discover_java_home() == str(supported)


# --- what the callers get ---------------------------------------------------

def test_configure_environment_exports_the_chosen_jdk(only_these, tmp_path, monkeypatch) -> None:
    import os
    import sys

    only_these()
    make_jdk(tmp_path, "openjdk@26", "26.0.2")
    supported = make_jdk(tmp_path, "openjdk@21", "21.0.12")
    monkeypatch.delenv("PYSPARK_PYTHON", raising=False)
    monkeypatch.delenv("PYSPARK_DRIVER_PYTHON", raising=False)

    assert configure_environment() == str(supported)
    assert os.environ["JAVA_HOME"] == str(supported)
    # The worker interpreter is the other half of this module's job: macOS puts
    # a 3.9 first on PATH that fails inside PySpark.
    assert os.environ["PYSPARK_PYTHON"] == sys.executable
