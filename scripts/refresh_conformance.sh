#!/bin/sh
# Regenerate the pinned Spark answers from a live Spark.
#
# The gate compares the Go engine against testdata/conformance/spark.golden.json
# and needs nothing but Go to run. This is how that file stays true: run it when
# the case list changes, when Spark is upgraded, or when a divergence is fixed
# and has to be struck off the known list.
#
# Spark is not a test dependency on purpose. It needs a JVM, a Python
# environment and half a minute of startup, and a gate that heavy is a gate
# people find ways not to run.
set -eu

root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

# A Homebrew Spark ships its own Python and expects a JAVA_HOME that
# /usr/libexec/java_home does not know about when the JDK was installed by
# Homebrew too. Both are set here rather than left to the shell, so the script
# runs the same way for whoever runs it next.
: "${JAVA_HOME:=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home}"
export JAVA_HOME
PATH="$JAVA_HOME/bin:$PATH"
export PATH

spark_python=${SPARK_PYTHON:-/opt/homebrew/opt/apache-spark/libexec/python}
if [ -d "$spark_python" ]; then
	py4j=$(ls "$spark_python"/lib/py4j-*-src.zip 2>/dev/null | head -1)
	PYTHONPATH="$spark_python:$py4j:${PYTHONPATH:-}"
	export PYTHONPATH
fi

if ! python3 -c 'import pyspark' >/dev/null 2>&1; then
	echo "pyspark is not importable. Install Spark, or set SPARK_PYTHON to its python directory." >&2
	exit 1
fi
if ! java -version >/dev/null 2>&1; then
	echo "no JVM on PATH. Set JAVA_HOME to a JDK." >&2
	exit 1
fi

cases=testdata/conformance/cases.json
golden=testdata/conformance/spark.golden.json
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

go build -o "$tmp/conformance" ./cmd/conformance
python3 scripts/spark_eval.py "$cases" "$tmp/conformance" > "$tmp/spark.json"

# Only replace the golden once the run produced something, so an interrupted
# Spark cannot empty the file the gate depends on.
if [ ! -s "$tmp/spark.json" ]; then
	echo "the Spark run produced nothing; the golden is unchanged" >&2
	exit 1
fi
mv "$tmp/spark.json" "$golden"

echo "refreshed $golden"
echo "now run: go test ./internal/conform/  — it will name any divergence that"
echo "appeared, and any listed one that has stopped diverging."
