"""Reveal on Spark: the pipeline step and the two SQL functions, on the JVM.

The work is done by the Artio reveal jar (`jvm/reveal` in this repository,
`artio-reveal-spark_<scala>.jar`): two Spark SQL functions,

    artio_detokenize(token, purpose, column)                 -- class pci
    artio_decrypt(value, subject, purpose, column, class)    -- subject is 'type:id'

a rule that lifts them out of a projection, and an operator that reveals a
partition's values in batches through the jar's HTTP client. No Python worker
and no pickling is involved: the same jar behaves the same way on every Spark
line it is built for, whatever the Python version.

**The pipeline step.** `apply_reveal` replaces each column carrying `reveal`
(contract 1.12) with a call to those functions right after the block is read,
before its filters, transforms and joins, so everything downstream sees the
clear value, as on the Go engine.

**The SQL functions.** A session gets them either from its configuration,
``spark.sql.extensions=com.xogtatech.artio.reveal.RevealExtensions`` with the
jar on ``spark.jars`` (the engine does this; it is also what a cluster or
Databricks configuration sets), or at run time with `register(spark)`. The
extension lifts the reveals at analysis, which is what makes every projection
batch. Registered at run time, a projection over inline local data (VALUES,
a small local DataFrame) is folded by Spark before the hook runs and reveals one
value per request. They are never part of the transform registry
(`registry.generate` refuses every ``artio_`` name): a pipeline document reveals
through `reveal`, which the vault grants per purpose, not through a call.

**Configuration** travels as Spark conf, ``spark.artio.reveal.*``, set on the
driver from the arguments or the environment (`ARTIO_VAULT_URI`,
`ARTIO_KEYRING_URI`, `ARTIO_REVEAL_TOKEN_FILE`, `ARTIO_REVEAL_BATCH`,
`ARTIO_REVEAL_TIMEOUT`, `ARTIO_REVEAL_CA_FILE`, `ARTIO_REVEAL_CLIENT_CERT`,
`ARTIO_REVEAL_CLIENT_KEY`, `ARTIO_ALLOW_LOOPBACK_HTTP`). It is read where
the plan is made and shipped inside it; no secret is in it. The identity token
is read from its path on the executor for every request, so the path must
resolve there (a token the platform projects onto every node, or local mode).

**Fail closed.** A refusal or an unreachable vault fails the task and so the
query; every message starts with `MARKER`. The engine names the failure
`REVEAL_REFUSED` (the vault said no) or `REVEAL_FAILED` (see
`interpreter.execute`).
"""

from __future__ import annotations

import glob
import logging
import os
from typing import Any, Dict, Mapping, Optional

_log = logging.getLogger(__name__)

MARKER = "artio-reveal:"
VAULT_TOKEN = "vault-token"
ENCRYPT = "encrypt"

#: The extension class a session is configured with.
EXTENSIONS = "com.xogtatech.artio.reveal.RevealExtensions"
#: Names the jar for the engine's sessions; otherwise the build output in this
#: repository is used when it exists.
JAR_VARIABLE = "ETL_ENGINE_REVEAL_JAR"
CONF_PREFIX = "spark.artio.reveal."
#: Spark's own setting for the files it spills and shuffles.
IO_ENCRYPTION = "spark.io.encryption.enabled"

SQL_DETOKENIZE = "artio_detokenize"
SQL_DECRYPT = "artio_decrypt"

#: Spark conf key -> environment variable.
_SETTINGS = (
    ("custodyUri", "ARTIO_VAULT_URI"),
    ("keyringUri", "ARTIO_KEYRING_URI"),
    ("tokenFile", "ARTIO_REVEAL_TOKEN_FILE"),
    ("batch", "ARTIO_REVEAL_BATCH"),
    ("timeout", "ARTIO_REVEAL_TIMEOUT"),
    ("caFile", "ARTIO_REVEAL_CA_FILE"),
    ("clientCert", "ARTIO_REVEAL_CLIENT_CERT"),
    ("clientKey", "ARTIO_REVEAL_CLIENT_KEY"),
    ("allowLoopbackHttp", "ARTIO_ALLOW_LOOPBACK_HTTP"),
)


class RevealError(RuntimeError):
    """A reveal did not happen. Never carries a value."""

    def __init__(self, message: str) -> None:
        super().__init__("{} {}".format(MARKER, message))


class RevealConfigError(RevealError):
    """The session was not given what a reveal needs."""


def default_jar(scala: str) -> Optional[str]:
    """The jar this repository's `jvm/reveal/build.sh` writes, when it exists."""
    here = os.path.dirname(os.path.abspath(__file__))
    root = os.path.abspath(os.path.join(here, "..", "..", "..", "..", ".."))
    path = os.path.join(root, "jvm", "reveal", "target", "artio-reveal-spark_{}.jar".format(scala))
    return path if os.path.isfile(path) else None


def installed_scala() -> Optional[str]:
    """The Scala line of the installed Spark, read off its jars: a pip pyspark's
    own, else $SPARK_HOME/jars (a cluster's Spark, as on a Cloudera node)."""
    try:
        import pyspark
    except ImportError:
        return None
    jars = glob.glob(os.path.join(os.path.dirname(pyspark.__file__), "jars", "scala-library-*.jar"))
    if not jars and os.environ.get("SPARK_HOME"):
        jars = glob.glob(os.path.join(os.environ["SPARK_HOME"], "jars", "scala-library-*.jar"))
    if not jars:
        return None
    version = os.path.basename(jars[0])[len("scala-library-"):-len(".jar")]
    return ".".join(version.split(".")[:2])


def session_jar(environ: Optional[Mapping[str, str]] = None) -> Optional[str]:
    """The reveal jar an engine session should load: `ETL_ENGINE_REVEAL_JAR`,
    else this repository's build output for the installed Spark's Scala."""
    environ = environ if environ is not None else os.environ
    named = environ.get(JAR_VARIABLE, "").strip()
    if named:
        if not os.path.isfile(named):
            raise FileNotFoundError("{} names {}, which does not exist".format(JAR_VARIABLE, named))
        return named
    scala = installed_scala()
    return default_jar(scala) if scala else None


def session_configuration(existing: Mapping[str, str], environ: Optional[Mapping[str, str]] = None) -> Dict[str, str]:
    """What a session needs for reveal: the jar on spark.jars and the extension
    in spark.sql.extensions, merged with what is already configured. Empty when
    there is no jar."""
    jar = session_jar(environ)
    if not jar:
        return {}

    def merged(key: str, value: str) -> str:
        parts = [part for part in existing.get(key, "").split(",") if part.strip()]
        return ",".join(parts + ([value] if value not in parts else []))

    settings = {"spark.jars": merged("spark.jars", jar), "spark.sql.extensions": merged("spark.sql.extensions", EXTENSIONS)}
    # A join or a sort after a reveal writes clear values to Spark's local
    # directories when it does not fit in memory. Spark encrypts those files
    # under a key of the application when it is told to, at its start and no later.
    if IO_ENCRYPTION not in existing:
        settings[IO_ENCRYPTION] = "true"
    return settings


def _warn_if_spills_are_clear(spark: Any) -> None:
    """A session that somebody else made, a cluster's for one, is theirs to
    configure: what it does with revealed values is said, and not refused."""
    if spark.sparkContext.getConf().get(IO_ENCRYPTION, "false").strip().lower() != "true":
        _log.warning(
            "REVEAL_SPILL_NOT_ENCRYPTED: this Spark session has no %s=true, so what it spills after a reveal "
            "lies in the clear in its local directories. Set it where the session is made, or keep "
            "spark.local.dir on an encrypted disk", IO_ENCRYPTION)


def configure(spark: Any, environ: Optional[Mapping[str, str]] = None, **overrides: Optional[str]) -> None:
    """Put the reveal configuration on the session's conf: each setting from its
    keyword (``custody_uri``, ``keyring_uri``, ``token_file``, ``query_id``,
    ``batch``, ``timeout``, ``ca_file``, ``client_cert``, ``client_key``,
    ``allow_loopback_http``), else the environment; a setting given neither keeps
    whatever the conf already holds."""
    environ = environ if environ is not None else os.environ
    keyword = {
        "custodyUri": "custody_uri", "keyringUri": "keyring_uri", "tokenFile": "token_file",
        "batch": "batch", "timeout": "timeout", "caFile": "ca_file", "clientCert": "client_cert",
        "clientKey": "client_key", "allowLoopbackHttp": "allow_loopback_http",
    }
    for key, variable in _SETTINGS:
        value = overrides.get(keyword[key])
        if value is None:
            value = environ.get(variable) or None
        if value is not None:
            spark.conf.set(CONF_PREFIX + key, str(value))
    if overrides.get("query_id"):
        spark.conf.set(CONF_PREFIX + "queryId", str(overrides["query_id"]))


def _jvm_reveal(spark: Any):
    try:
        cls = spark._jvm.com.xogtatech.artio.reveal.Reveal
        cls.functions()  # a JavaPackage (class not on the classpath) is not callable
        return cls
    except Exception as failure:  # noqa: BLE001 - any failure means the jar is absent
        raise RevealConfigError(
            "the Artio reveal jar is not on this session's classpath: start the session with "
            "artio-reveal-spark_<scala>.jar on spark.jars (and, preferably, spark.sql.extensions={})".format(EXTENSIONS)
        ) from failure


def _registered(spark: Any) -> bool:
    try:
        return bool(spark._jsparkSession.sessionState().functionRegistry()
                    .functionExists(spark._jvm.org.apache.spark.sql.catalyst.FunctionIdentifier(SQL_DETOKENIZE)))
    except Exception:  # noqa: BLE001
        return False


def register(spark: Any, *, query_id: Optional[str] = None, **settings: Optional[str]) -> None:
    """Make `artio_detokenize` and `artio_decrypt` callable on this session.

    Settings come from the keywords, else the environment (see `configure`).
    A session configured with the extension already has the functions; this
    then only sets the configuration. Otherwise it registers them through the
    jar, which must be on the session's classpath."""
    configure(spark, query_id=query_id, **settings)
    reveal = _jvm_reveal(spark)
    if not _registered(spark):
        reveal.register(spark._jsparkSession)


def _literal(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _identifier(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def column_label(block: Any, column: Any) -> str:
    """The column as the grant names it: `reveal.column`, else `<table>.<name>`
    when the source names a table, else `<block>.<name>` (the Go engine's rule)."""
    if column.reveal is not None and column.reveal.column:
        return column.reveal.column
    table = getattr(block.source, "table", None)
    return "{}.{}".format(table or block.name, column.name)


def reveal_expression(block: Any, column: Any) -> str:
    """The SQL expression that reveals one column of a block."""
    spec = column.reveal
    label = column_label(block, column)
    value = "CAST({} AS STRING)".format(_identifier(column.name))
    if spec.protection == VAULT_TOKEN:
        return "{}({}, {}, {})".format(SQL_DETOKENIZE, value, _literal(spec.purpose), _literal(label))
    if spec.protection == ENCRYPT:
        subject = "concat({}, CAST({} AS STRING))".format(
            _literal(spec.subject_type + ":"), _identifier(spec.subject_column))
        return "{}({}, {}, {}, {}, {})".format(
            SQL_DECRYPT, value, subject, _literal(spec.purpose), _literal(label), _literal(spec.data_class))
    raise RevealConfigError("protection {!r} cannot be revealed".format(spec.protection))


def apply_reveal(frame: Any, block: Any, run_id: Optional[str], environ: Optional[Mapping[str, str]] = None) -> Any:
    """Replace every `reveal` column of `block` in `frame` with its clear value."""
    columns = [column for column in block.columns if getattr(column, "reveal", None) is not None]
    if not columns:
        return frame
    environ = environ if environ is not None else os.environ
    from pyspark.sql import functions as F  # noqa: N812

    spark = frame.sparkSession
    _warn_if_spills_are_clear(spark)
    configure(spark, environ, query_id=run_id)
    for column in columns:
        needs = "ARTIO_VAULT_URI" if column.reveal.protection == VAULT_TOKEN else "ARTIO_KEYRING_URI"
        key = "custodyUri" if column.reveal.protection == VAULT_TOKEN else "keyringUri"
        if not spark.conf.get(CONF_PREFIX + key, None):
            raise RevealConfigError("{} is not set; there is no vault to ask".format(needs))
    if not spark.conf.get(CONF_PREFIX + "tokenFile", None):
        raise RevealConfigError(
            "ARTIO_REVEAL_TOKEN_FILE is not set; a reveal is granted to a workload identity, "
            "and this engine has none to present"
        )
    reveal = _jvm_reveal(spark)
    if not _registered(spark):
        reveal.register(spark._jsparkSession)
    for column in columns:
        frame = frame.withColumn(column.name, F.expr(reveal_expression(block, column)))
    return frame
