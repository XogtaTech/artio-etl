#!/usr/bin/env bash

set -euo pipefail

REPOSITORY="https://github.com/apache/iceberg.git"
PULL_REQUEST="14984"
COMMIT="fd0d03b72b263471935f9acd45ed9bafb5f052b3"
EXPECTED_SHA256="47354f1357269d13ee41e4b809fd5e7ca4dc1f186deb18145b4848e0aaaf57af"
ARTIFACT="iceberg-spark-runtime-4.2_2.13-fd0d03b.jar"

if [[ $# -ne 1 ]]; then
  echo "usage: setup/build-iceberg-spark42.sh OUTPUT_DIRECTORY" >&2
  exit 2
fi
if [[ -z "${JAVA_HOME:-}" || ! -x "$JAVA_HOME/bin/java" ]]; then
  echo "JAVA_HOME must name a JDK 17 or 21" >&2
  exit 2
fi

output_directory="$1"
work_directory="$(mktemp -d "${TMPDIR:-/tmp}/etl-engine-iceberg.XXXXXX")"
trap 'rm -rf "$work_directory"' EXIT

git -C "$work_directory" init --quiet
git -C "$work_directory" fetch --quiet --depth 1 "$REPOSITORY" "refs/pull/$PULL_REQUEST/head"
actual_commit="$(git -C "$work_directory" rev-parse FETCH_HEAD)"
if [[ "$actual_commit" != "$COMMIT" ]]; then
  echo "Iceberg PR $PULL_REQUEST moved: expected $COMMIT, found $actual_commit" >&2
  exit 1
fi
git -C "$work_directory" checkout --quiet --detach "$COMMIT"

JAVA_HOME="$JAVA_HOME" "$work_directory/gradlew" --no-daemon --rerun-tasks -p "$work_directory" \
  -DsparkVersions=4.2 \
  :iceberg-spark:iceberg-spark-runtime-4.2_2.13:shadowJar

source_jar_count="$(find "$work_directory" -type f -name "$ARTIFACT" -print | wc -l | tr -d ' ')"
if [[ "$source_jar_count" -ne 1 ]]; then
  echo "expected one $ARTIFACT, found $source_jar_count" >&2
  find "$work_directory" -type f -name 'iceberg-spark-runtime-4.2_2.13-*.jar' -print >&2
  exit 1
fi
source_jar="$(find "$work_directory" -type f -name "$ARTIFACT" -print)"
actual_sha256="$(shasum -a 256 "$source_jar" | awk '{print $1}')"
if [[ "$actual_sha256" != "$EXPECTED_SHA256" ]]; then
  echo "Iceberg runtime checksum mismatch: expected $EXPECTED_SHA256, found $actual_sha256" >&2
  exit 1
fi

mkdir -p "$output_directory"
destination="$output_directory/$ARTIFACT"
cp "$source_jar" "$destination"
printf '%s  %s\n' "$actual_sha256" "$(basename "$destination")" > "$destination.sha256"
cat > "$destination.provenance" <<PROVENANCE
repository=$REPOSITORY
pull_request=$PULL_REQUEST
commit=$COMMIT
upstream_artifact=$ARTIFACT
sha256=$actual_sha256
PROVENANCE

printf '%s\n' "$destination"