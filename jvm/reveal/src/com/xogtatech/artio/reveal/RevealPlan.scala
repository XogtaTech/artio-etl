package com.xogtatech.artio.reveal

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.{FunctionIdentifier, InternalRow}
import org.apache.spark.sql.catalyst.expressions.{
  Alias, Attribute, AttributeReference, AttributeSet, Expression, ExpressionInfo,
  GenericInternalRow, JoinedRow, NamedExpression, UnsafeProjection}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project, UnaryNode}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy, UnaryExecNode}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, StringType}
import org.apache.spark.unsafe.types.UTF8String

/** `artio_detokenize(token, purpose, column)` and
  * `artio_decrypt(value, subject, purpose, column, class)`.
  *
  * Both are JVM expressions: no Python worker, no pickling, the same on every
  * Spark line. In a SELECT list the `ExtractReveal` rule lifts them into a
  * `RevealEval` node, whose operator reveals a partition's values in batches,
  * as Spark itself does for Python UDFs. Anywhere else (a WHERE clause, say)
  * they still work, one value per request. Purpose, column and class must be
  * constant strings: they are what the vault's grant is checked against. */
abstract class RevealExpression extends Expression with CodegenFallback {
  def protection: String
  /** The value inputs: the protected value, and for decrypt the subject. */
  def inputs: Seq[Expression]
  def constants: Seq[Expression]

  override def children: Seq[Expression] = inputs ++ constants
  override def dataType: DataType = StringType
  override def nullable: Boolean = true
  // Deterministic, Catalyst's default: the same input gives the same clear
  // value. What keeps the optimizer from duplicating a call to the vault is
  // that ExtractReveal lifts every reveal out of its projection at analysis,
  // before any optimizer rule runs; Catalyst also refuses non-deterministic
  // expressions outside a projection, filter or aggregate.
  override def foldable: Boolean = false

  private def constant(e: Expression, what: String): String = {
    if (!e.foldable) throw new IllegalArgumentException(s"$prettyName: the $what must be a constant string")
    val v = e.eval()
    if (v == null) throw new IllegalArgumentException(s"$prettyName: the $what must not be null")
    v.toString
  }

  lazy val request: RevealRequest = {
    val names = Seq("purpose", "column", "class")
    val vals = constants.zip(names).map { case (e, n) => constant(e, n) }
    RevealRequest(protection, vals(0), vals(1), if (vals.length > 2) vals(2) else "pci")
  }

  /** One row, one request: the fallback outside a SELECT list. */
  override def eval(row: InternalRow): Any = {
    val values = inputs.map(e => Option(e.eval(row)).map(_.toString).orNull).toArray
    if (values(0) == null || values(0).isEmpty) return Option(values(0)).map(UTF8String.fromString).orNull
    val conf = RevealConfFromSession.get()
    val subjects = if (values.length > 1) Array(values(1)) else null
    UTF8String.fromString(RevealClient(conf).reveal(request, Array(values(0)), subjects)(0))
  }
}

case class ArtioDetokenize(token: Expression, purpose: Expression, column: Expression) extends RevealExpression {
  override def protection: String = Protection.VaultToken
  override def inputs: Seq[Expression] = Seq(token)
  override def constants: Seq[Expression] = Seq(purpose, column)
  override def prettyName: String = "artio_detokenize"
  override protected def withNewChildrenInternal(c: IndexedSeq[Expression]): Expression =
    copy(token = c(0), purpose = c(1), column = c(2))
}

case class ArtioDecrypt(value: Expression, subject: Expression, purpose: Expression, column: Expression,
    dataClass: Expression) extends RevealExpression {
  override def protection: String = Protection.Encrypt
  override def inputs: Seq[Expression] = Seq(value, subject)
  override def constants: Seq[Expression] = Seq(purpose, column, dataClass)
  override def prettyName: String = "artio_decrypt"
  override protected def withNewChildrenInternal(c: IndexedSeq[Expression]): Expression =
    copy(value = c(0), subject = c(1), purpose = c(2), column = c(3), dataClass = c(4))
}

/** Reads the configuration where the plan is made: Spark conf keys
  * (spark.artio.reveal.*), then the environment. The query id defaults to the
  * application id. */
object RevealConfFromSession {
  def get(): RevealConf = {
    val sql = SQLConf.get
    val conf = RevealConf.from(k => Option(sql.getConfString(k, null)))
    if (conf.queryId != null) conf
    else conf.copy(queryId = SparkSession.getActiveSession.map(_.sparkContext.applicationId).orNull)
  }
}

/** The reveals of one projection, evaluated over its child. Output: the
  * child's columns, then one string column per reveal. */
case class RevealEval(reveals: Seq[RevealExpression], resultAttrs: Seq[Attribute], child: LogicalPlan)
    extends UnaryNode {
  override def output: Seq[Attribute] = child.output ++ resultAttrs
  override def producedAttributes: AttributeSet = AttributeSet(resultAttrs)
  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan = copy(child = newChild)
}

/** Lifts reveal expressions out of a projection into a RevealEval below it. */
object ExtractReveal extends Rule[LogicalPlan] {
  private def hasReveal(e: Expression): Boolean = e.find(_.isInstanceOf[RevealExpression]).isDefined

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformUp {
    case Project(list, child) if list.exists(hasReveal) =>
      val found = list.flatMap(_.collect { case r: RevealExpression => r }).distinct
      // A reveal nested in another reveal's input is not something a grant
      // describes; refuse it rather than guess an order.
      found.foreach { r =>
        if (r.inputs.exists(hasReveal))
          throw new IllegalArgumentException(s"${r.prettyName}: a reveal cannot take another reveal as its input")
      }
      val attrs = found.zipWithIndex.map { case (r, i) =>
        AttributeReference(s"artio_reveal_$i", StringType, nullable = true)()
      }
      val byReveal: Map[Expression, Attribute] = found.zip(attrs).toMap
      val rewritten = list.map { ne =>
        ne.transformDown { case r: RevealExpression if byReveal.contains(r) => byReveal(r) } match {
          case n: NamedExpression => n
          case other => Alias(other, ne.name)()
        }
      }
      Project(rewritten, RevealEval(found, attrs, child))
  }
}

object RevealStrategy extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case RevealEval(reveals, attrs, child) =>
      RevealEvalExec(reveals, attrs, planLater(child), RevealConfFromSession.get()) :: Nil
    case _ => Nil
  }
}

/** Reveals a partition's rows a batch at a time: each reveal's inputs for up
  * to `conf.batch` rows go to the vault in one request (deduplicated by the
  * client), and the rows come out with the clear values appended. */
case class RevealEvalExec(reveals: Seq[RevealExpression], resultAttrs: Seq[Attribute], child: SparkPlan,
    revealConf: RevealConf) extends UnaryExecNode {
  override def output: Seq[Attribute] = child.output ++ resultAttrs
  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan = copy(child = newChild)

  override protected def doExecute(): RDD[InternalRow] = {
    val reveals = this.reveals
    val requests = reveals.map(_.request)
    val inputSchema = child.output
    val outputSchema = output
    val resultAttrs = this.resultAttrs
    val conf = this.revealConf
    // Fail on the driver for what is visibly missing, before any task runs.
    requests.foreach(r => conf.endpoint(r.protection))
    if (conf.tokenFile == null)
      throw new RevealException(
        "ARTIO_REVEAL_TOKEN_FILE is not set; a reveal is granted to a workload identity, and there is none to present",
        0, "config")
    child.execute().mapPartitions { rows =>
      val inputProjections = reveals.map(r => UnsafeProjection.create(r.inputs, inputSchema))
      val outProjection = UnsafeProjection.create(outputSchema, inputSchema ++ resultAttrs)
      val client = RevealClient(conf)
      // Copy before grouping: the child reuses one row object, and grouped
      // buffers whatever it is handed.
      rows.map(_.copy()).grouped(conf.batch).flatMap { group =>
        val batch = group.toIndexedSeq
        val revealed: Seq[Array[String]] = reveals.indices.map { i =>
          val proj = inputProjections(i)
          val n = batch.length
          val values = new Array[String](n)
          val subjects = if (reveals(i).inputs.length > 1) new Array[String](n) else null
          var j = 0
          while (j < n) {
            val in = proj(batch(j))
            values(j) = if (in.isNullAt(0)) null else in.getUTF8String(0).toString
            if (subjects != null) subjects(j) = if (in.isNullAt(1)) null else in.getUTF8String(1).toString
            j += 1
          }
          client.reveal(requests(i), values, subjects)
        }
        val joined = new JoinedRow()
        batch.indices.iterator.map { j =>
          val extra = new GenericInternalRow(revealed.map(a => Option(a(j)).map(UTF8String.fromString).orNull: Any).toArray)
          outProjection(joined(batch(j), extra)).copy()
        }
      }
    }
  }
}

/** `spark.sql.extensions=com.xogtatech.artio.reveal.RevealExtensions`: the
  * functions, the rule and the operator, from the session's first query. */
class RevealExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(ext: SparkSessionExtensions): Unit = {
    Reveal.functions.foreach(ext.injectFunction)
    // At analysis, so no optimizer rule ever sees a reveal inside a
    // projection (Spark 3.3's ConvertToLocalRelation would otherwise evaluate
    // one over inline data on the driver, a row at a time); and again in the
    // optimizer for projections that rules create later.
    ext.injectPostHocResolutionRule(_ => ExtractReveal)
    ext.injectOptimizerRule(_ => ExtractReveal)
    ext.injectPlannerStrategy(_ => RevealStrategy)
  }
}

/** Registration on a session that is already running (a notebook): the same
  * functions, rule and operator, through the session's experimental hooks.
  * From PySpark: `spark._jvm.com.xogtatech.artio.reveal.Reveal.register(spark._jsparkSession)`. */
object Reveal {
  type Builder = Seq[Expression] => Expression

  private def args(name: String, n: Int, e: Seq[Expression]): Unit =
    if (e.length != n) throw new IllegalArgumentException(s"$name takes $n arguments, got ${e.length}")

  val functions: Seq[(FunctionIdentifier, ExpressionInfo, Builder)] = Seq(
    (FunctionIdentifier("artio_detokenize"),
      new ExpressionInfo(classOf[ArtioDetokenize].getName, null, "artio_detokenize"),
      (e: Seq[Expression]) => { args("artio_detokenize", 3, e); ArtioDetokenize(e(0), e(1), e(2)) }),
    (FunctionIdentifier("artio_decrypt"),
      new ExpressionInfo(classOf[ArtioDecrypt].getName, null, "artio_decrypt"),
      (e: Seq[Expression]) => { args("artio_decrypt", 5, e); ArtioDecrypt(e(0), e(1), e(2), e(3), e(4)) }))

  def register(session: Object): Unit = {
    // Reflection, because the session type moved between Spark 3 and 4; the
    // methods called are the same on both.
    val state = session.getClass.getMethod("sessionState").invoke(session)
    val registry = state.getClass.getMethod("functionRegistry").invoke(state)
    // Temporary functions, as spark.udf.register makes them: the registry's
    // createOrReplaceTempFunction(name, builder, source) is the same on every
    // Spark line, where registerFunction's identifier rules are not.
    val method = registry.getClass.getMethods.find { m =>
      val p = m.getParameterTypes
      m.getName == "createOrReplaceTempFunction" && p.length == 3 &&
        p(0) == classOf[String] && p(2) == classOf[String]
    }.getOrElse(throw new IllegalStateException("this Spark has no createOrReplaceTempFunction(name, builder, source)"))
    functions.foreach { case (id, _, builder) => method.invoke(registry, id.funcName, builder, "scala_udf") }
    val experimental = session.getClass.getMethod("experimental").invoke(session)
    val cls = experimental.getClass
    val rules = cls.getMethod("extraOptimizations").invoke(experimental).asInstanceOf[Seq[Rule[LogicalPlan]]]
    if (!rules.contains(ExtractReveal))
      cls.getMethod("extraOptimizations_$eq", classOf[Seq[_]]).invoke(experimental, rules :+ ExtractReveal)
    val strategies = cls.getMethod("extraStrategies").invoke(experimental).asInstanceOf[Seq[SparkStrategy]]
    if (!strategies.contains(RevealStrategy))
      cls.getMethod("extraStrategies_$eq", classOf[Seq[_]]).invoke(experimental, strategies :+ RevealStrategy)
  }
}
