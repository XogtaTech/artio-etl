package com.xogtatech.artio.reveal

import java.io.IOException
import java.net.{InetAddress, InetSocketAddress, ProxySelector, SocketAddress, URI}

/** HTTPS_PROXY, HTTP_PROXY and NO_PROXY for the reveal client.
  *
  * The rule is artio-ingest's docs/PROXY.md, and testdata/proxy-conformance.json
  * (a copy of its test vectors, kept equal to artio-ingest's by ci/check.sh) is
  * what this object passes, through pyspark/engine/tests/test_reveal_proxy.py,
  * as internal/proxyenv (Go) and services/api's egressproxy (Python) do. In
  * short:
  *
  *   - https and wss destinations use HTTPS_PROXY, http and ws HTTP_PROXY;
  *     HTTP_PROXY never carries an https destination, and ALL_PROXY is not
  *     read. Each variable is read upper case first; an empty value is unset;
  *     both spellings set to different values is refused.
  *   - The JVM reaches a proxy over http only (its HTTP proxy is spoken to in
  *     clear, and SOCKS is another mechanism), so any other scheme is refused
  *     when the plan is made, naming the variable, even when no request would
  *     use it. A bare host:port is http; a missing port is 80 (never the JDK's
  *     own 443 default for https.proxyPort).
  *   - NO_PROXY entries: * (everything), a name (itself and its subdomains),
  *     .name or *.name (subdomains only), an IP address, a CIDR, and a name or
  *     address with :port, the port honoured. A name never matches an
  *     IP-literal destination. A malformed entry is refused, naming the
  *     variable and the entry's position, even when no proxy is set.
  *   - Always direct: loopback (localhost, *.localhost, 127.0.0.0/8, ::1),
  *     link-local (169.254.0.0/16, fe80::/10, where cloud metadata lives), the
  *     metadata names (metadata.google.internal, fd00:ec2::254, fd00:ec2::23)
  *     and the in-cluster Kubernetes API (KUBERNETES_SERVICE_HOST,
  *     kubernetes.default, kubernetes.default.svc and the names under it),
  *     however an address is written (inet_aton's forms such as 2852039166
  *     or 0251.0376.0251.0376, and the NAT64 prefix 64:ff9b::/96).
  *
  * The JDK's java.net.http.HttpClient reads only its own proxy properties, and
  * http.nonProxyHosts cannot say this rule (ports, subdomains only, CIDR
  * ranges, a name never matching an address), so the client is given a
  * ProxySelector that applies it: nothing is written to the JVM's system
  * properties, and no other client in the JVM is affected. The variables are
  * read where the plan is made (the driver) and travel inside the plan's
  * configuration without credentials, so every executor decides the same way
  * whatever its own environment holds. An explicit -Dhttps.proxyHost or
  * -Dhttp.proxyHost given to the JVM wins over the variables, as it does in
  * artio-dr and Orchestra's runners (artio-ingest docs/PROXY.md, "Explicit JVM
  * properties"): the JVM's own selector (its -D proxy and http.nonProxyHosts)
  * decides, the always-direct destinations stay direct, and each -D value
  * that disagrees with the variables is warned. TLS is end to end through the
  * proxy's CONNECT tunnel and verified against the vault's name. The JDK
  * client sends no proxy credentials taken from a URL, so the user and
  * password of a proxy URL are dropped here (and never logged); a proxy that
  * requires them answers 407 and the reveal fails closed. */
object ProxyEnv {

  /** The proxy URL schemes this runtime reaches a proxy over. */
  val Schemes: Seq[String] = Seq("http")

  private val DefaultPorts = Map("http" -> 80, "ws" -> 80, "https" -> 443, "wss" -> 443)

  /** A proxy, without its credentials. */
  final case class Proxy(host: String, port: Int, hadCredentials: Boolean) {
    private def h = if (host.contains(":")) "[" + host + "]" else host
    /** scheme://host:port, the default port written: what the plan carries. */
    def url: String = "http://" + h + ":" + port
    /** For a log line or a record. */
    def redacted: String = "http://" + (if (hadCredentials) "REDACTED@" else "") + h + ":" + port
  }

  /** One NO_PROXY entry. */
  private final case class Entry(net: Array[Byte], bits: Int, suffix: String, matchHost: Boolean, port: Int) {
    def matches(host: String, port: Int, ip: Option[Array[Byte]]): Boolean =
      if (this.port != 0 && this.port != port) false
      else if (net != null) ip.exists(a => inNet(a, net, bits))
      else if (ip.isDefined) false // a name never matches an address
      else host.endsWith(suffix) || (matchHost && host == suffix.drop(1))
  }

  /** One reading of the variables. */
  final class Rule private[ProxyEnv] (val https: Option[Proxy], val http: Option[Proxy], val noProxyRaw: String,
      noProxyAll: Boolean, entries: Seq[Entry], k8sHost: String) {

    /** The proxy a request to scheme://host:port goes through, or None for a
      * direct connection (port -1: the scheme's default). */
    def proxyFor(scheme: String, rawHost: String, rawPort: Int): Option[Proxy] = {
      val s = Option(scheme).getOrElse("").toLowerCase
      val p = s match {
        case "https" | "wss" => https
        case "http" | "ws"   => http
        case _               => None
      }
      if (p.isEmpty || rawHost == null) return None
      val host = normHost(rawHost)
      val port = if (rawPort > 0) rawPort else DefaultPorts.getOrElse(s, -1)
      if (alwaysDirect(host) || bypassed(host, port)) None else p
    }

    def proxyFor(uri: URI): Option[Proxy] =
      if (uri == null) None else proxyFor(uri.getScheme, uri.getHost, uri.getPort)

    def alwaysDirect(rawHost: String): Boolean = {
      val host = normHost(rawHost)
      if (Set("localhost", "metadata.google.internal", "kubernetes.default", "kubernetes.default.svc")(host) ||
          host.endsWith(".localhost") || host.startsWith("kubernetes.default.svc.")) return true
      val ip = ipLiteral(host)
      if (k8sHost.nonEmpty) {
        if (host == k8sHost) return true
        if (ip.isDefined && ipLiteral(k8sHost).exists(java.util.Arrays.equals(_, ip.get))) return true
      }
      // 2852039166, 0xa9fea9fe, 0251.0376.0251.0376, 169.254.43518: not an
      // address to the URL parser, but one to a resolver that reads the host
      // as inet_aton does; an address in the NAT64 prefix is the IPv4 one it
      // embeds.
      ip.orElse(inetAton(host)).map(nat64).exists { a =>
        if (a.length == 4) (a(0) & 0xff) == 127 || ((a(0) & 0xff) == 169 && (a(1) & 0xff) == 254)
        else inNet(a, Loopback6, 128) || inNet(a, LinkLocal6, 10) || Metadata6.exists(inNet(a, _, 128))
      }
    }

    private def bypassed(host: String, port: Int): Boolean =
      noProxyAll || { val ip = ipLiteral(host); entries.exists(_.matches(host, port, ip)) }

    /** The proxy as a run records it: credentials REDACTED, both as
      * "https:<a> http:<b>" when they differ; None when there is none. */
    def record: Option[String] = (https.map(_.redacted), http.map(_.redacted)) match {
      case (Some(a), Some(b)) if a != b => Some(s"https:$a http:$b")
      case (a, b)                        => a.orElse(b)
    }

    /** The JDK selector that applies this rule. */
    def selector: ProxySelector = new ProxySelector {
      override def select(uri: URI): java.util.List[java.net.Proxy] = proxyFor(uri) match {
        case Some(p) => java.util.Collections.singletonList[java.net.Proxy](new java.net.Proxy(java.net.Proxy.Type.HTTP,
          InetSocketAddress.createUnresolved(p.host, p.port)))
        case None => java.util.Collections.singletonList[java.net.Proxy](java.net.Proxy.NO_PROXY)
      }
      override def connectFailed(uri: URI, sa: SocketAddress, ioe: IOException): Unit = ()
    }
  }

  private val Loopback6 = InetAddress.getByName("::1").getAddress
  private val LinkLocal6 = InetAddress.getByName("fe80::").getAddress
  private val Metadata6 = Seq("fd00:ec2::254", "fd00:ec2::23").map(InetAddress.getByName(_).getAddress)

  private def inNet(a: Array[Byte], net: Array[Byte], bits: Int): Boolean =
    a.length == net.length && (0 until bits).forall { i =>
      val m = 0x80 >> (i % 8)
      (a(i / 8) & m) == (net(i / 8) & m)
    }

  private def normHost(h: String): String = {
    var s = Option(h).getOrElse("").trim.toLowerCase
    if (s.startsWith("[") && s.endsWith("]")) s = s.substring(1, s.length - 1)
    val zone = s.indexOf('%')
    if (zone >= 0) s = s.substring(0, zone) // fe80::1%eth0
    s.stripSuffix(".")
  }

  private val V4 = """(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})""".r

  /** The address a literal names, never resolving a name: IPv4 as 4 bytes, an
    * IPv4-mapped IPv6 address as its IPv4 address, other IPv6 as 16 bytes. */
  private def ipLiteral(s: String): Option[Array[Byte]] = s match {
    case V4(parts @ _*) =>
      if (parts.forall(_.toInt <= 255)) Some(parts.map(_.toInt.toByte).toArray) else None
    case _ if s.contains(":") && s.forall(c => Character.digit(c, 16) >= 0 || c == ':' || c == '.') =>
      try Some(InetAddress.getByName(s).getAddress) catch { case _: Exception => None }
    case _ => None
  }

  private val Nat64Prefix = InetAddress.getByName("64:ff9b::").getAddress

  /** The IPv4 address an address in 64:ff9b::/96 embeds; any other address
    * as it is. */
  private def nat64(a: Array[Byte]): Array[Byte] =
    if (a.length == 16 && inNet(a, Nat64Prefix, 96)) a.slice(12, 16) else a

  private val AtonPart = """0[xX][0-9a-fA-F]+|0[0-7]*|[1-9][0-9]*""".r

  /** host as inet_aton reads it: one to four parts, each decimal, 0x hex or
    * 0-led octal, the last filling the remaining bytes; None for a name. */
  private def inetAton(host: String): Option[Array[Byte]] = {
    val parts = host.split("\\.", -1)
    if (parts.length > 4 || !parts.forall(p => AtonPart.pattern.matcher(p).matches())) return None
    val big = parts.map { p =>
      if (p.length > 2 && (p(1) == 'x' || p(1) == 'X')) BigInt(p.substring(2), 16)
      else if (p.length > 1 && p(0) == '0') BigInt(p.substring(1), 8)
      else BigInt(p)
    }
    if (big.init.exists(_ > 0xff) || big.last >= (BigInt(1) << (8 * (5 - big.length)))) return None
    val vals = big.map(_.toLong)
    val n = vals.init.zipWithIndex.foldLeft(vals.last) { case (acc, (v, i)) => acc | (v << (8 * (3 - i))) }
    Some(Array((n >> 24).toByte, (n >> 16).toByte, (n >> 8).toByte, n.toByte))
  }

  private def refuse(message: String) = new RevealException(message, 0, "config")

  /** Reads the variables through get (a Spark conf key, else the
    * environment), refusing one that is not usable, naming it and never
    * echoing its value. */
  def load(get: String => Option[String]): Rule = {
    val (httpsName, httpsRaw) = pick(get, "HTTPS_PROXY")
    val (httpName, httpRaw) = pick(get, "HTTP_PROXY")
    val (noName, noRaw) = pick(get, "NO_PROXY")
    val https = parse(httpsName, httpsRaw)
    val http = parse(httpName, httpRaw)
    var all = false
    val entries = scala.collection.mutable.ArrayBuffer[Entry]()
    if (noRaw.nonEmpty) {
      val parts = noRaw.split(",", -1)
      parts.zipWithIndex.foreach { case (part, i) =>
        val p = part.trim.toLowerCase
        if (p == "*") all = true
        else if (p.nonEmpty) parseEntry(p) match {
          case Right(e) => entries += e
          case Left(reason) => throw refuse(
            s"$noName entry ${i + 1} of ${parts.length} is not usable ($reason); an entry is *, a name, .name, " +
              "*.name, an IP address or a CIDR, a name or address optionally with :port; fix or remove it")
        }
      }
    }
    new Rule(https, http, noRaw, all, entries.toSeq, normHost(get("KUBERNETES_SERVICE_HOST").getOrElse("")))
  }

  private def pick(get: String => Option[String], upper: String): (String, String) = {
    val lower = upper.toLowerCase
    val u = get(upper).map(_.trim).getOrElse("")
    val l = get(lower).map(_.trim).getOrElse("")
    if (u.nonEmpty && l.nonEmpty && u != l)
      throw refuse(s"$upper and $lower are both set and differ; set one of them, or both to the same value")
    if (u.nonEmpty) (upper, u) else if (l.nonEmpty) (lower, l) else (upper, "")
  }

  private def entryPort(s: String): Either[String, Int] =
    if (s.isEmpty) Left("an empty port")
    else if (!s.forall(_.isDigit)) Left("a port that is not a number")
    else {
      val n = if (s.length > 6) -1 else s.toInt
      if (n < 1 || n > 65535) Left("a port outside 1 to 65535") else Right(n)
    }

  private def nameReason(name: String): String = {
    if (name.isEmpty) return "no host"
    val labels = name.split("\\.", -1)
    labels.foreach { l =>
      if (l.isEmpty) return "an empty label"
      if (!l.forall(c => (c >= 'a' && c <= 'z') || c.isDigit || c == '-' || c == '_'))
        return if (l.contains('*')) "a * that is not a leading *." else "a character a host name does not have"
    }
    if (labels.last.forall(_.isDigit)) "a partial IP address (use a CIDR)" else ""
  }

  private def parseEntry(p: String): Either[String, Entry] = {
    if (p.contains("/")) {
      val slash = p.indexOf('/')
      val (addr, bitsRaw) = (p.substring(0, slash), p.substring(slash + 1))
      val bad = Left("a / that is not a CIDR (an entry is not a URL or a path)")
      val raw = ipLiteral(addr) match {
        case Some(a) if addr.contains(":") && a.length == 4 => None // an IPv4-mapped range: not a usable CIDR here
        case other => other
      }
      if (raw.isEmpty || bitsRaw.isEmpty || !bitsRaw.forall(_.isDigit) || bitsRaw.length > 3) return bad
      val bits = bitsRaw.toInt
      if (bits > raw.get.length * 8) return bad
      return Right(Entry(raw.get, bits, "", matchHost = false, 0))
    }
    if (p.exists(c => c.isWhitespace || "@?#".contains(c)))
      return Left("white space or a character a host name does not have")
    ipLiteral(p).foreach(a => return Right(Entry(a, a.length * 8, "", matchHost = false, 0)))
    var host = p
    var port = 0
    if (p.startsWith("[")) {
      val close = p.indexOf(']')
      if (close < 0) return Left("an unclosed [")
      host = p.substring(1, close)
      val rest = p.substring(close + 1)
      if (rest.nonEmpty) {
        if (!rest.startsWith(":")) return Left("brackets around something that is not an IPv6 address")
        entryPort(rest.substring(1)) match {
          case Left(r)  => return Left(r)
          case Right(n) => port = n
        }
      }
      if (!host.contains(":")) return Left("brackets around something that is not an IPv6 address")
      return ipLiteral(host) match {
        case Some(a) => Right(Entry(a, a.length * 8, "", matchHost = false, port))
        case None    => Left("brackets around something that is not an IPv6 address")
      }
    }
    val colon = p.lastIndexOf(':')
    if (colon >= 0) {
      host = p.substring(0, colon)
      entryPort(p.substring(colon + 1)) match {
        case Left(r)  => return Left(r)
        case Right(n) => port = n
      }
    }
    ipLiteral(host).foreach(a => return Right(Entry(a, a.length * 8, "", matchHost = false, port)))
    host = host.stripSuffix(".")
    var matchHost = true
    if (host.startsWith("*.")) { host = host.substring(2); matchHost = false }
    else if (host.startsWith(".")) { host = host.substring(1); matchHost = false }
    val reason = nameReason(host)
    if (reason.nonEmpty) Left(reason) else Right(Entry(null, 0, "." + host, matchHost, port))
  }

  /** Parses a proxy value; empty is none. A value that is not usable is
    * refused, naming the variable and never repeating the value. */
  def parse(name: String, raw: String): Option[Proxy] = {
    if (raw == null || raw.trim.isEmpty) return None
    def no(why: String) = refuse(s"$name is not a usable proxy URL ($why); set it to http://host:port or unset it")
    val v = raw.trim
    if (v.exists(_.isWhitespace)) throw no("it contains white space")
    val sep = v.indexOf("://")
    val (scheme, rest) = if (sep >= 0) (v.substring(0, sep).toLowerCase, v.substring(sep + 3)) else ("http", v)
    if (!Schemes.contains(scheme))
      throw no(s"scheme '$scheme' is not one this client reaches a proxy over (${Schemes.mkString(", ")}): " +
        "the JVM speaks to an HTTP proxy in clear, with TLS to the destination inside the tunnel")
    if (rest.exists(c => c == '?' || c == '#')) throw no("a proxy URL has no query or fragment")
    val slash = rest.indexOf('/')
    val (authority, path) = if (slash >= 0) (rest.substring(0, slash), rest.substring(slash)) else (rest, "")
    if (path.nonEmpty && path != "/") throw no("a proxy URL has no path")
    val at = authority.lastIndexOf('@')
    val hostPort = authority.substring(at + 1)
    val (host, portRaw) =
      if (hostPort.startsWith("[")) {
        val close = hostPort.indexOf(']')
        if (close < 0) throw no("it does not parse as a URL")
        val after = hostPort.substring(close + 1)
        if (after.nonEmpty && !after.startsWith(":")) throw no("it does not parse as a URL")
        val h = hostPort.substring(1, close)
        if (!h.contains(":") || ipLiteral(h).isEmpty) throw no("it does not parse as a URL")
        (h, if (after.isEmpty) None else Some(after.substring(1)))
      } else {
        val c = hostPort.lastIndexOf(':')
        if (c >= 0) (hostPort.substring(0, c), Some(hostPort.substring(c + 1))) else (hostPort, None)
      }
    if (host.isEmpty) throw no("it names no host")
    if (!host.contains(":") && !host.forall(ch => ch.isLetterOrDigit || ch == '.' || ch == '-' || ch == '_'))
      throw no("it does not parse as a URL")
    val port = portRaw match {
      case None                                         => 80
      case Some("")                                     => throw no("the port is empty")
      case Some(s) if s.forall(_.isDigit) && s.length <= 5 && s.toInt >= 1 && s.toInt <= 65535 => s.toInt
      case Some(_)                                      => throw no("the port is not a number from 1 to 65535")
    }
    Some(Proxy(host.toLowerCase, port, at >= 0))
  }

  /** The destination's scheme, host and port from a URL, without resolving
    * anything; port -1 when the URL has none. */
  private def destination(url: String): (String, String, Int) = {
    val sep = url.indexOf("://")
    val scheme = url.substring(0, sep)
    var authority = url.substring(sep + 3).takeWhile(c => c != '/' && c != '?' && c != '#')
    authority = authority.substring(authority.lastIndexOf('@') + 1)
    val (host, port) =
      if (authority.startsWith("[")) {
        val close = authority.indexOf(']')
        val after = authority.substring(close + 1)
        (authority.substring(1, close).replace("%25", "%"), if (after.startsWith(":")) after.substring(1) else "")
      } else {
        val c = authority.lastIndexOf(':')
        if (c >= 0) (authority.substring(0, c), authority.substring(c + 1)) else (authority, "")
      }
    (scheme, host, if (port.isEmpty) -1 else port.toInt)
  }

  /** What a request to url does with the variables in env and no others:
    * "direct", "proxy http://host:port", or "refused <message>". For the
    * conformance vectors (pyspark/engine/tests/test_reveal_proxy.py). */
  def decideJava(env: java.util.Map[String, String], url: String): String = {
    val rule = try load(k => Option(env.get(k))) catch {
      case e: RevealException => return "refused " + e.getMessage
    }
    val (scheme, host, port) = destination(url)
    rule.proxyFor(scheme, host, port).map("proxy " + _.url).getOrElse("direct")
  }

  /** The record for the variables in env (null when there is none). */
  def recordJava(env: java.util.Map[String, String]): String =
    load(k => Option(env.get(k))).record.orNull

  def schemesJava(): java.util.List[String] = new java.util.ArrayList[String](java.util.Arrays.asList(Schemes: _*))

  /** The JVM proxy properties that, given explicitly, win over the variables. */
  val ExplicitProperties: Seq[String] = Seq("https.proxyHost", "http.proxyHost")

  /** Whether this JVM was given an explicit -Dhttps.proxyHost or -Dhttp.proxyHost. */
  def explicitProxy(current: String => Option[String]): Boolean =
    ExplicitProperties.exists(k => current(k).exists(_.trim.nonEmpty))

  /** The -D proxy properties of this JVM that disagree with the rule, each as
    * a warning: an explicit -D wins, so the variable's value is not what the
    * vault requests use. */
  def disagreements(rule: Rule, current: String => Option[String]): Seq[String] = {
    def wanted(p: Option[Proxy], host: String, port: String) =
      p.toSeq.flatMap(x => Seq(host -> x.host, port -> x.port.toString))
    (wanted(rule.https, "https.proxyHost", "https.proxyPort") ++ wanted(rule.http, "http.proxyHost", "http.proxyPort"))
      .collect {
        case (k, v) if current(k).exists(_ != v) =>
          s"-D$k=${current(k).get} is set explicitly and wins over the value from the environment ($v) " +
            "for vault requests"
      }
  }

  def disagreementsJava(httpsProxy: String, current: java.util.Map[String, String]): java.util.List[String] =
    disagreementsJava(httpsProxy, null, current)

  def disagreementsJava(httpsProxy: String, httpProxy: String,
      current: java.util.Map[String, String]): java.util.List[String] = {
    val rule = load {
      case "HTTPS_PROXY" => Option(httpsProxy)
      case "HTTP_PROXY"  => Option(httpProxy)
      case _             => None
    }
    new java.util.ArrayList[String](java.util.Arrays.asList(disagreements(rule, k => Option(current.get(k))): _*))
  }

  /** The selector a reveal client gets when the JVM was given an explicit
    * proxy: the always-direct destinations direct, everything else as the
    * JVM's default selector (its -D proxy and http.nonProxyHosts) decides. */
  def explicitSelector(rule: Rule, fallback: () => ProxySelector): ProxySelector = new ProxySelector {
    override def select(uri: URI): java.util.List[java.net.Proxy] = {
      val jvm = fallback()
      if (uri == null || uri.getHost == null || rule.alwaysDirect(uri.getHost) || jvm == null)
        java.util.Collections.singletonList[java.net.Proxy](java.net.Proxy.NO_PROXY)
      else jvm.select(uri)
    }
    override def connectFailed(uri: URI, sa: SocketAddress, ioe: IOException): Unit =
      Option(fallback()).foreach(_.connectFailed(uri, sa, ioe))
  }

  /** What a reveal client's selector does for url, given the variables in env
    * and this JVM's own proxy properties and default selector: "direct",
    * "proxy host:port" or "refused <message>". For the tests
    * (test_reveal_proxy.py). */
  def selectJava(env: java.util.Map[String, String], url: String): String = {
    val rule = try load(k => Option(env.get(k))) catch {
      case e: RevealException => return "refused " + e.getMessage
    }
    val current: String => Option[String] = k => Option(System.getProperty(k)).filter(_.nonEmpty)
    val selector =
      if (explicitProxy(current)) Some(explicitSelector(rule, () => ProxySelector.getDefault))
      else rule.record.map(_ => rule.selector)
    selector.map(_.select(URI.create(url)).get(0)).getOrElse(java.net.Proxy.NO_PROXY) match {
      case p if p.`type`() == java.net.Proxy.Type.DIRECT => "direct"
      case p =>
        val addr = p.address().asInstanceOf[InetSocketAddress]
        "proxy " + addr.getHostString + ":" + addr.getPort
    }
  }

  private val announced = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()

  /** The selector for a reveal client. An explicit -Dhttps.proxyHost or
    * -Dhttp.proxyHost wins: the JVM's own selector decides, the always-direct
    * destinations kept direct, and each disagreeing -D value is warned once.
    * Otherwise the rule's selector when the variables name a proxy, saying so
    * once per JVM per proxy on stderr; None (the JVM's own default) when they
    * do not. */
  def selectorFor(conf: RevealConf): Option[ProxySelector] = {
    val rule = load {
      case "HTTPS_PROXY"             => Option(conf.httpsProxy)
      case "HTTP_PROXY"              => Option(conf.httpProxy)
      case "NO_PROXY"                => Option(conf.noProxy)
      case "KUBERNETES_SERVICE_HOST" => Option(System.getenv("KUBERNETES_SERVICE_HOST"))
      case _                         => None
    }
    val current: String => Option[String] = k => Option(System.getProperty(k)).filter(_.nonEmpty)
    if (explicitProxy(current)) {
      val props = ExplicitProperties.flatMap(k => current(k).map(v => s"-D$k=$v")).mkString(" ")
      if (announced.add("explicit\u0000" + props + "\u0000" + rule.record.getOrElse(""))) {
        disagreements(rule, current).foreach(w => System.err.println("WARNING: artio-reveal: " + w))
        System.err.println(s"WARNING: artio-reveal: vault requests use this JVM's explicit proxy ($props) and " +
          "http.nonProxyHosts, not HTTPS_PROXY/HTTP_PROXY/NO_PROXY; loopback, link-local and metadata addresses " +
          "and the in-cluster Kubernetes API stay direct. TLS is still end to end and verified against the " +
          "vault's name.")
      }
      return Some(explicitSelector(rule, () => ProxySelector.getDefault))
    }
    rule.record.map { record =>
      if (announced.add(record + "\u0000" + rule.noProxyRaw)) System.err.println(warning(record, rule.noProxyRaw))
      rule.selector
    }
  }

  def warning(record: String, noProxy: String): String =
    s"WARNING: artio-reveal: vault requests go through the proxy $record; " +
      s"NO_PROXY=${Option(noProxy).filter(_.nonEmpty).getOrElse("(unset)")}. The proxy chooses the address each " +
      "connection reaches; TLS is still end to end and verified against the vault's name, never the proxy's. " +
      "Always direct: loopback, link-local and metadata addresses, and the in-cluster Kubernetes API."
}
