#!/bin/sh
# Builds the Artio reveal jar for one Spark line, with that Spark's own Scala.
#
#   jvm/reveal/build.sh <spark jars dir> [<out dir>]
#
# <spark jars dir> is $SPARK_HOME/jars, or the jars directory inside a pip
# pyspark. Spark distributions carry scala-compiler for the shell, so nothing
# else is needed: no Maven, no sbt, no download. The Scala version (2.12 for
# Spark 3.5, 2.13 for Spark 4) is read from the scala-library jar and
# names the output, artio-reveal-spark_<scala>.jar. Build the Scala 2.12 jar
# against the floor's Spark (3.5.4); it runs on later 3.5 releases. Scala 2.12
# writes Java 8 class files whatever -target says, as every Spark 3 jar is;
# they run on Java 17. The Scala 2.13 jar (Spark 4) is Java 17 class files.
set -eu

jars=${1:?usage: build.sh <spark jars dir> [<out dir>]}
out=${2:-$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)/target}
src=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)/src

lib=$(ls "$jars"/scala-library-*.jar 2>/dev/null | head -1)
[ -n "$lib" ] || { echo "build.sh: no scala-library jar in $jars" >&2; exit 1; }
full=$(basename "$lib" .jar | sed 's/^scala-library-//')
scala=$(echo "$full" | cut -d. -f1,2)

java=${JAVA_HOME:+$JAVA_HOME/bin/}java
classes=$(mktemp -d)
trap 'rm -rf "$classes"' EXIT

case "$scala" in
	2.12) target="-target:jvm-1.8" ;;
	*) target="-target:17" ;;
esac
# shellcheck disable=SC2046 # one argument per .scala file; the repo's own source tree has no spaces in its paths
"$java" -cp "$jars/*" scala.tools.nsc.Main -usejavacp -nowarn $target \
	-d "$classes" $(find "$src" -name '*.scala')

mkdir -p "$out"
jar="$out/artio-reveal-spark_$scala.jar"
python3 - "$classes" "$jar" "$full" <<'PY'
import os, sys, zipfile
classes, jar, scala = sys.argv[1:]
with zipfile.ZipFile(jar, "w", zipfile.ZIP_DEFLATED) as z:
    z.writestr("META-INF/MANIFEST.MF",
               "Manifest-Version: 1.0\nImplementation-Title: artio-reveal-spark\n"
               "Built-With-Scala: {}\n\n".format(scala))
    for root, _, files in os.walk(classes):
        for name in sorted(files):
            path = os.path.join(root, name)
            z.write(path, os.path.relpath(path, classes))
PY
echo "$jar (Scala $full)"
