#!/bin/sh
# What this gate ran against.
#
# A green gate is a claim about a build in an environment, and the second half
# is usually left implicit — which is fine until a release behaves differently
# from the machine it was gated on and nobody can say what was different. The
# versions are printed rather than pinned to exact strings: pinning them makes
# the gate fail on a routine toolchain bump, which trains people to edit the
# pin without reading it. What is enforced is the one version the code itself
# declares, because a toolchain older than go.mod asks for is not a difference
# of environment but a build that should not have been attempted.
set -eu

root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

echo "go          $(go version 2>/dev/null || echo 'absent')"
echo "go.mod      $(awk '/^go /{print $2; exit}' go.mod)"
echo "node        $(node --version 2>/dev/null || echo 'absent')"
echo "python      $(python3 --version 2>/dev/null || echo 'absent')"
# The same JAVA_HOME default as scripts/refresh_conformance.sh, so this reports
# the JDK that would actually be used rather than whichever one is on PATH —
# which on a Homebrew machine is often none at all.
: "${JAVA_HOME:=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home}"
if [ -x "$JAVA_HOME/bin/java" ]; then
	echo "java        $("$JAVA_HOME/bin/java" -version 2>&1 | head -1)"
else
	echo "java        absent — the pinned Spark answers cannot be refreshed on this machine"
fi
echo "spark       $(spark-submit --version 2>&1 | sed -n 's/.*version \([0-9.]*\).*/\1/p' | head -1 || echo absent)"
echo "spark pinned $(grep -o 'Spark [0-9][0-9.]*' docs/CONFORMANCE.md | head -1 | sed 's/Spark //' || echo unknown)"
echo "os          $(uname -sr)"
echo "arch        $(uname -m)"

# The one hard check. A toolchain below what go.mod declares does not build the
# code that was tested, whatever the rest of the gate says afterwards.
declared=$(awk '/^go /{print $2; exit}' go.mod)
running=$(go env GOVERSION 2>/dev/null | sed 's/^go//')
if [ -n "$declared" ] && [ -n "$running" ]; then
	lowest=$(printf '%s\n%s\n' "$declared" "$running" | sort -V | head -1)
	if [ "$lowest" != "$declared" ]; then
		echo "TOOLCHAIN_TOO_OLD: go.mod declares $declared, this is $running" >&2
		exit 1
	fi
fi
