#!/usr/bin/env bash
#
# Container entrypoint: one image, several roles.
#
#   api                serve the control plane
#   engine <args…>     run an engine command (validate, plan, dry-run, run)
#   doctor             report whether this container can run pipelines
#   e2e                the end-to-end check the compose file runs

set -euo pipefail

role="${1:-api}"
shift || true

case "$role" in
  api)
    exec python3 -m control_plane.main --host 0.0.0.0 --port "${PORT:-8000}"
    ;;
  engine)
    exec python3 -m etl_engine.main "$@"
    ;;
  doctor)
    exec python3 pyspark/setup/doctor.py "$@"
    ;;
  e2e)
    exec bash pyspark/setup/e2e.sh "$@"
    ;;
  *)
    # Anything else is run verbatim, so `docker run … bash` still works.
    exec "$role" "$@"
    ;;
esac
