# Runtime image for the engine and the control plane (blueprint row 32).
#
# One image runs both: they share the contracts in schemas/ and the engine
# package, and splitting them would mean keeping two copies of the same
# validators in step. The entrypoint chooses which to start.
#
# Jars are resolved at build time into the image's Ivy cache, so a container
# start does not depend on Maven Central being reachable — a run that fails
# because a repository was down is not a pipeline problem, and should not look
# like one.

FROM eclipse-temurin:21-jdk-noble

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

# The base image tag fixes the Ubuntu release; the archive keeps only the
# current patch level of each package, so pinning exact versions here would
# break the build at the next security update rather than make it repeatable.
# hadolint ignore=DL3008
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-pip python3-venv curl \
 && rm -rf /var/lib/apt/lists/*

# The runtime user. The API and the engine run as uid 10001, never as root;
# the interpreter, the virtualenv and the source stay root-owned, so the
# process cannot rewrite the code it runs. It can write only its home (the Ivy
# cache, Spark scratch) and the working directory: the pipelines the API saves
# into examples/, and the metastore_db and spark-warehouse a local Hive run
# creates beside it.
RUN groupadd --system --gid 10001 artio \
 && useradd --system --uid 10001 --gid artio --home-dir /home/artio --create-home \
      --shell /usr/sbin/nologin artio

WORKDIR /opt/etl-engine

# Dependencies first: they change far less often than the source, so an edit to
# a validator does not re-download Spark.
RUN python3 -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
RUN pip install --quiet "pip==26.3.1" \
 && pip install --quiet \
      "pyspark==4.2.1" "jsonschema==4.26.0" "requests==2.34.2" \
      "fastapi==0.168.0" "uvicorn==0.56.0" "pydantic==2.14.4"

# The build context is the repository root (`docker build -f pyspark/setup/Dockerfile .`):
# the schemas and examples are the ones artio-etl reads too, and the engine
# resolves them as <root>/schemas from where it sits at <root>/pyspark/engine/src.
COPY schemas/ ./schemas/
COPY examples/ ./examples/
COPY pyspark/engine/ ./pyspark/engine/
COPY services/api/ ./services/api/
COPY pyspark/setup/ ./pyspark/setup/

ENV PYTHONPATH=/opt/etl-engine/pyspark/engine/src:/opt/etl-engine/services/api/src \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/venv/bin/python \
    JAVA_HOME=/opt/java/openjdk

# Cobrix reads the mainframe formats Spark has no reader for. Pre-resolving it
# also proves at build time that the coordinate matches the installed Spark,
# rather than at the first EBCDIC read in production.
ARG COBRIX_PACKAGE=za.co.absa.cobrix:spark-cobol_2.13:2.9.9
ARG ICEBERG_PACKAGE=
ENV ETL_ENGINE_PACKAGES="${COBRIX_PACKAGE}${ICEBERG_PACKAGE:+,${ICEBERG_PACKAGE}}"

COPY pyspark/setup/entrypoint.sh /usr/local/bin/entrypoint
RUN chmod 0755 /usr/local/bin/entrypoint \
 && chown artio:artio /opt/etl-engine /opt/etl-engine/examples

# Everything from here runs as the runtime user, so the jars resolve into its
# Ivy cache (/home/artio) and doctor checks the environment it will really have.
USER 10001:10001
ENV HOME=/home/artio
RUN python3 pyspark/setup/resolve_packages.py \
 && python3 pyspark/setup/doctor.py

EXPOSE 8000
# Probes the API when this container is serving it; an engine or doctor
# container has nothing to probe and reports healthy.
HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
  CMD ["/usr/local/bin/entrypoint", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/entrypoint"]
CMD ["api"]
