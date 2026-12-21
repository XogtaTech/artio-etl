package com.xogtatech.artio.reveal

import java.net.URI

/** HTTPS_PROXY and NO_PROXY for the reveal client, as the JVM's own proxy
  * properties.
  *
  * The JDK's HTTP client reads https.proxyHost, https.proxyPort and
  * http.nonProxyHosts, never the environment, so an operator who sets only
  * HTTPS_PROXY would otherwise get direct connections from the JVM and proxied
  * ones from every other Artio client. The variables are read where the plan
  * is made (the driver) and travel inside the plan's configuration, so the
  * executors apply the same mapping whatever their own environment holds.
  *
  * An explicit -Dhttps.proxyHost (or the other two) always wins; a mapping
  * that disagrees with it is warned. Loopback, link-local and metadata
  * addresses and the in-cluster Kubernetes API are always direct. TLS is end
  * to end through the proxy's CONNECT tunnel and verified against the vault's
  * name. The JDK client does not send proxy credentials taken from a URL, so
  * the user and password of HTTPS_PROXY are dropped here (and never logged);
  * a proxy that requires them answers 407 and the reveal fails closed. */
object ProxyEnv {

  /** A proxy, without its credentials. */
  final case class Proxy(host: String, port: Int, hadCredentials: Boolean) {
    private def h = if (host.contains(":")) "[" + host + "]" else host
    /** The URL the plan carries: no credentials. */
    def url: String = "http://" + h + ":" + port
    /** For a log line. */
    def redacted: String = "http://" + (if (hadCredentials) "***@" else "") + h + ":" + port
  }

  /** Destinations never sent to a proxy, as http.nonProxyHosts patterns. */
  val AlwaysDirect: Seq[String] = Seq(
    "localhost", "*.localhost", "127.*", "[::1]", "0.0.0.0", "169.254.*", "[fe80:*",
    "metadata.google.internal", "[fd00:ec2::254]", "[fd00:ec2::23]")

  /** Parses a proxy value; null or blank is none. A malformed value is refused,
    * naming the variable and never repeating the value. */
  def parse(name: String, raw: String): Option[Proxy] = {
    if (raw == null || raw.trim.isEmpty) return None
    def refuse(why: String) = new RevealException(
      s"$name is not a valid proxy URL (http://host:port): $why", 0, "config")
    val v = raw.trim
    val withScheme = if (v.contains("://")) v else "http://" + v
    val uri = try new URI(withScheme) catch { case _: Exception => throw refuse("it does not parse as a URL") }
    if (uri.getScheme == null || !uri.getScheme.equalsIgnoreCase("http"))
      throw refuse("the JVM reaches a proxy over http:// CONNECT only")
    val host = Option(uri.getHost).map(_.stripPrefix("[").stripSuffix("]")).filter(_.nonEmpty)
      .getOrElse(throw refuse("it names no host, or its port is not a number"))
    if (withScheme.endsWith(":") || withScheme.endsWith(":/")) throw refuse("the port is empty")
    val port = if (uri.getPort == -1) 80 else uri.getPort
    if (port < 1 || port > 65535) throw refuse("the port is not 1-65535")
    val path = Option(uri.getRawPath).getOrElse("")
    if ((path.nonEmpty && path != "/") || uri.getRawQuery != null || uri.getRawFragment != null)
      throw refuse("a proxy URL has no path, query or fragment")
    Some(Proxy(host, port, uri.getRawUserInfo != null))
  }

  /** The HTTPS proxy from a lookup (a Spark conf key, then the environment),
    * upper case first as every other Artio client reads it. */
  def fromLookup(get: String => Option[String]): Option[Proxy] = {
    val (name, raw) = get("HTTPS_PROXY").filter(_.trim.nonEmpty).map(("HTTPS_PROXY", _))
      .orElse(get("https_proxy").filter(_.trim.nonEmpty).map(("https_proxy", _)))
      .getOrElse(("HTTPS_PROXY", null))
    parse(name, raw)
  }

  /** NO_PROXY as http.nonProxyHosts patterns, plus the always-direct ones.
    * None when NO_PROXY is "*": no proxy at all. Entries the JDK's patterns
    * cannot say (a CIDR range off an octet boundary) are returned as warnings
    * and are proxied. */
  def nonProxyHosts(noProxy: String, kubernetesHost: String): Option[(String, Seq[String])] = {
    val patterns = scala.collection.mutable.LinkedHashSet[String]()
    val warnings = scala.collection.mutable.ArrayBuffer[String]()
    AlwaysDirect.foreach(patterns += _)
    Option(kubernetesHost).map(_.trim).filter(_.nonEmpty).foreach { k =>
      patterns += (if (k.contains(":")) "[" + k + "]" else k)
    }
    val entries = Option(noProxy).getOrElse("").split(",").map(_.trim.toLowerCase).filter(_.nonEmpty)
    if (entries.contains("*")) return None
    val cidr = """(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})/(\d{1,2})""".r
    def add(p: String): Unit = patterns += p
    entries.foreach {
      case cidr(a, b, c, d, bits) => bits.toInt match {
        case 8  => add(s"$a.*")
        case 16 => add(s"$a.$b.*")
        case 24 => add(s"$a.$b.$c.*")
        case 32 => add(s"$a.$b.$c.$d")
        case _ =>
          warnings += s"NO_PROXY entry $a.$b.$c.$d/$bits cannot be expressed as http.nonProxyHosts; " +
            "the JVM sends it to the proxy (name the range on octet boundaries)"
          ()
      }
      case e if e.startsWith("[") || e.count(_ == ':') > 1 =>
        add("[" + e.stripPrefix("[").takeWhile(_ != ']') + "]")
      case e =>
        val host = e.replaceAll(""":\d+$""", "").stripPrefix("*")
        if (host.startsWith(".")) { add("*" + host); add(host.drop(1)) }
        else { add(host); add("*." + host) }
    }
    Some((patterns.mkString("|"), warnings.toSeq))
  }

  /** What to set: each JVM property the proxy maps to, unless it is already
    * set, and a warning for each one already set to something else. */
  def plan(proxy: Option[Proxy], noProxy: String, kubernetesHost: String,
      current: String => Option[String]): (Map[String, String], Seq[String]) = proxy match {
    case None => (Map.empty, Seq.empty)
    case Some(p) =>
      nonProxyHosts(noProxy, kubernetesHost) match {
        case None => (Map.empty, Seq.empty)
        case Some((patterns, warnings)) =>
          val wanted = Seq("https.proxyHost" -> p.host, "https.proxyPort" -> p.port.toString,
            "http.nonProxyHosts" -> patterns)
          val set = wanted.filter { case (k, _) => current(k).isEmpty }.toMap
          val disagree = wanted.collect {
            case (k, v) if current(k).exists(_ != v) =>
              s"-D$k=${current(k).get} is set explicitly and wins over the value from HTTPS_PROXY/NO_PROXY ($v)"
          }
          (set, warnings ++ disagree)
      }
  }

  /** Java-friendly plan, for callers without Scala collections (and tests). */
  def planJava(httpsProxy: String, noProxy: String, kubernetesHost: String,
      current: java.util.Map[String, String]): java.util.Map[String, String] = {
    val (set, warnings) = plan(parse("HTTPS_PROXY", httpsProxy), noProxy, kubernetesHost, k => Option(current.get(k)))
    val out = new java.util.LinkedHashMap[String, String]()
    set.foreach { case (k, v) => out.put(k, v) }
    warnings.zipWithIndex.foreach { case (w, i) => out.put("warning." + i, w) }
    out
  }

  private val applied = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()

  /** Applies the mapping to this JVM's system properties, once per JVM per
    * proxy, saying so on stderr. */
  def install(httpsProxy: String, noProxy: String): Unit = {
    val proxy = parse("HTTPS_PROXY", httpsProxy)
    if (proxy.isEmpty) return
    val key = httpsProxy + "\u0000" + noProxy
    if (!applied.add(key)) return
    ProxyEnv.synchronized {
      val (set, warnings) = plan(proxy, noProxy, System.getenv("KUBERNETES_SERVICE_HOST"),
        k => Option(System.getProperty(k)).filter(_.nonEmpty))
      set.foreach { case (k, v) => System.setProperty(k, v) }
      warnings.foreach(w => System.err.println("WARNING: artio-reveal: " + w))
      System.err.println(warning(proxy.get, noProxy))
    }
  }

  def warning(p: Proxy, noProxy: String): String =
    s"WARNING: artio-reveal: vault requests go through the proxy ${p.redacted} (HTTPS_PROXY); " +
      s"NO_PROXY=${Option(noProxy).filter(_.nonEmpty).getOrElse("(unset)")}. The proxy chooses the address each " +
      "connection reaches; TLS is still end to end and verified against the vault's name, never the proxy's. " +
      "Always direct: loopback, link-local and metadata addresses, and the in-cluster Kubernetes API."
}
