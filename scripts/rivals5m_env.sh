# shellcheck shell=bash
# Environment for the PySpark engine's driver: JDK 17 (Spark 4.2 needs 17 or 21)
# and no Homebrew Spark on PYTHONPATH, so the pyspark in pyspark/.venv is the one used.
export JAVA_HOME=${JAVA_HOME:-/opt/homebrew/opt/openjdk@17}
export PATH=$JAVA_HOME/bin:$PATH
unset PYTHONPATH
