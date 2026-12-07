#!/usr/bin/env bash

set -euo pipefail

REPOSITORY="https://github.com/apache/iceberg.git"
# apache/iceberg main, which has carried the Spark 4.2 module since 2026-09-04;
# no release does yet. The commit is fetched by hash, not a moving ref.
COMMIT="ea73769d120dc3819d8cfa2253b6dba4bb394886"
EXPECTED_SHA256="e09136ccaae285dc44520864315f945ae9cd2e23b765fec5be713302a03e5fbc"
ARTIFACT="iceberg-spark-runtime-4.2_2.13-ea73769.jar"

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
git -C "$work_directory" fetch --quiet --depth 1 "$REPOSITORY" "$COMMIT"
actual_commit="$(git -C "$work_directory" rev-parse FETCH_HEAD)"
if [[ "$actual_commit" != "$COMMIT" ]]; then
  echo "expected Iceberg commit $COMMIT, fetched $actual_commit" >&2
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
# The checksum holds for the machine it was recorded on. The jar is not
# byte-for-byte reproducible elsewhere: a hosted Linux runner with Temurin 17
# built the same commit to a different checksum (2026-12-07). The commit is
# what is pinned and is checked above whatever this says;
# ICEBERG_RUNTIME_CHECKSUM=record accepts the jar that commit built here and
# records its checksum in the provenance file instead of failing.
if [[ "$actual_sha256" != "$EXPECTED_SHA256" ]]; then
  if [[ "${ICEBERG_RUNTIME_CHECKSUM:-}" == "record" ]]; then
    echo "note: built checksum $actual_sha256 differs from the one recorded on the pinning machine ($EXPECTED_SHA256); recorded, not enforced" >&2
  else
    echo "Iceberg runtime checksum mismatch: expected $EXPECTED_SHA256, found $actual_sha256 (ICEBERG_RUNTIME_CHECKSUM=record accepts a build of the pinned commit on another machine)" >&2
    exit 1
  fi
fi

mkdir -p "$output_directory"
destination="$output_directory/$ARTIFACT"
cp "$source_jar" "$destination"
printf '%s  %s\n' "$actual_sha256" "$(basename "$destination")" > "$destination.sha256"
cat > "$destination.provenance" <<PROVENANCE
repository=$REPOSITORY
commit=$COMMIT
upstream_artifact=$ARTIFACT
sha256=$actual_sha256
PROVENANCE

printf '%s\n' "$destination"