#!/usr/bin/env bash
#
# Container entrypoint: one image, several roles.
#
#   api                serve the control plane
#   engine <args…>     run an engine command (validate, plan, dry-run, run)
#   doctor             report whether this container can run pipelines
#   e2e                the end-to-end check the compose file runs
#   healthcheck        the image's HEALTHCHECK: probes the API if this
#                      container serves it, otherwise reports healthy

set -euo pipefail

role="${1:-api}"
shift || true

case "$role" in
  api)
    # 0.0.0.0 is the container's own network namespace, which nothing reaches
    # except through a published port; docker-compose.yml publishes it on the
    # host's loopback only. The service still answers only loopback Host
    # headers (services/api/README.md).
    exec python3 services/api/control_plane.py \
      --host "${CONTROL_PLANE_HOST:-0.0.0.0}" --port "${PORT:-8000}" \
      --pipelines "${CONTROL_PLANE_PIPELINES:-/opt/etl-engine/examples}"
    ;;
  healthcheck)
    pid1="$(tr '\0' ' ' < /proc/1/cmdline 2>/dev/null || true)"
    case "$pid1" in
      *control_plane.py*) exec curl -fsS -o /dev/null "http://127.0.0.1:${PORT:-8000}/health" ;;
    esac
    exit 0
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
