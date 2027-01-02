package com.xogtatech.artio.reveal

import java.io.ByteArrayInputStream
import java.net.{ConnectException, InetAddress, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse, HttpTimeoutException}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.security.{KeyFactory, KeyStore, SecureRandom}
import java.security.cert.{CertificateFactory, X509Certificate}
import java.security.spec.PKCS8EncodedKeySpec
import java.time.Duration
import java.util.{Base64, UUID}
import java.util.concurrent.ConcurrentHashMap
import javax.net.ssl.{KeyManagerFactory, SSLContext, TrustManagerFactory}

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode

/** Every reveal failure starts its message with this, so an engine can find it
  * in a Spark error chain however deeply it is wrapped. */
object Marker {
  val Text = "artio-reveal:"
}

/** A reveal did not happen. Never carries a value, a token or a subject. */
class RevealException(message: String, val status: Int, val reason: String)
    extends RuntimeException(Marker.Text + " " + message)

/** Where the vaults are and how to prove who is asking. No secret inside: the
  * identity token is a path, read when each request is made, so a token the
  * platform rotates in place is picked up. Serializable: it travels to the
  * executors inside the plan. */
case class RevealConf(
    custodyUri: String,
    keyringUri: String,
    tokenFile: String,
    queryId: String,
    batch: Int,
    timeoutSeconds: Int,
    caFile: String,
    clientCert: String,
    clientKey: String,
    allowLoopbackHttp: Boolean,
    httpsProxy: String = null,
    noProxy: String = null,
    httpProxy: String = null) {

  def endpoint(protection: String): String = protection match {
    case Protection.VaultToken => RevealConf.check(custodyUri, "ARTIO_VAULT_URI", allowLoopbackHttp)
    case _                     => RevealConf.check(keyringUri, "ARTIO_KEYRING_URI", allowLoopbackHttp)
  }
}

object RevealConf {
  val Prefix = "spark.artio.reveal."
  val DefaultBatch = 4096
  val DefaultTimeoutSeconds = 60

  /** Builds the configuration from Spark conf keys, falling back to the
    * environment variables the other Artio clients read. */
  def from(get: String => Option[String]): RevealConf = {
    def env(name: String): Option[String] = Option(System.getenv(name)).filter(_.nonEmpty)
    def pick(key: String, env: String): String =
      get(Prefix + key).filter(_.nonEmpty).orElse(Option(System.getenv(env)).filter(_.nonEmpty)).orNull
    def number(key: String, env: String, default: Int): Int =
      Option(pick(key, env)).map { v =>
        val n = try v.trim.toInt catch { case _: NumberFormatException => -1 }
        if (n <= 0) throw new RevealException(s"$env/$Prefix$key must be a positive integer", 0, "config")
        n
      }.getOrElse(default)
    def keyed(key: String): Option[String] = get(Prefix + key).filter(_.trim.nonEmpty)
    val proxyRule = ProxyEnv.load {
      case "HTTPS_PROXY" => keyed("httpsProxy").orElse(env("HTTPS_PROXY"))
      case "https_proxy" => if (keyed("httpsProxy").isDefined) None else env("https_proxy")
      case "NO_PROXY"    => keyed("noProxy").orElse(env("NO_PROXY"))
      case "no_proxy"    => if (keyed("noProxy").isDefined) None else env("no_proxy")
      case other         => env(other)
    }
    RevealConf(
      custodyUri = pick("custodyUri", "ARTIO_VAULT_URI"),
      keyringUri = pick("keyringUri", "ARTIO_KEYRING_URI"),
      tokenFile = pick("tokenFile", "ARTIO_REVEAL_TOKEN_FILE"),
      queryId = pick("queryId", "ARTIO_REVEAL_QUERY_ID"),
      batch = number("batch", "ARTIO_REVEAL_BATCH", DefaultBatch),
      timeoutSeconds = number("timeout", "ARTIO_REVEAL_TIMEOUT", DefaultTimeoutSeconds),
      caFile = pick("caFile", "ARTIO_REVEAL_CA_FILE"),
      clientCert = pick("clientCert", "ARTIO_REVEAL_CLIENT_CERT"),
      clientKey = pick("clientKey", "ARTIO_REVEAL_CLIENT_KEY"),
      allowLoopbackHttp = Option(pick("allowLoopbackHttp", "ARTIO_ALLOW_LOOPBACK_HTTP")) match {
        case None | Some("0") => false
        case Some("1")        => true
        case Some(v) => throw new RevealException(
          s"ARTIO_ALLOW_LOOPBACK_HTTP/${Prefix}allowLoopbackHttp is '$v'; it is 1 or unset", 0, "config")
      },
      // Read here, on the driver, checked against the proxy rule and carried
      // in the plan without credentials, so every executor decides the same
      // way (ProxyEnv). A spark.artio.reveal.httpsProxy or .noProxy key takes
      // the place of both spellings of its variable.
      httpsProxy = proxyRule.https.map(_.url).orNull,
      httpProxy = proxyRule.http.map(_.url).orNull,
      noProxy = Option(proxyRule.noProxyRaw).filter(_.nonEmpty).orNull)
  }

  private val warned = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()

  /** A loopback address named literally: localhost, 127.0.0.0/8 or ::1. A
    * host name is not resolved, so a name that resolves to loopback is not
    * taken for one. */
  def isLoopback(host: String): Boolean = {
    if (host == null || host.isEmpty) return false
    val h = host.stripPrefix("[").stripSuffix("]")
    if (h.equalsIgnoreCase("localhost")) return true
    val literal = h.contains(":") || h.matches("""\d{1,3}(\.\d{1,3}){3}""")
    literal && (try InetAddress.getByName(h).isLoopbackAddress catch { case _: Exception => false })
  }

  /** An endpoint must be named and https. Plain http is accepted only to a
    * loopback address, and only with ARTIO_ALLOW_LOOPBACK_HTTP=1 (a
    * development or test vault on the same host), with a warning: the body
    * carries identities and card tokens, and the answer the clear values. */
  def check(uri: String, name: String, allowLoopbackHttp: Boolean): String = {
    if (uri == null || uri.isEmpty)
      throw new RevealException(s"$name is not set; there is no vault to ask", 0, "config")
    val parsed = try new URI(uri.trim) catch {
      case _: Exception => throw new RevealException(s"$name is not a URL", 0, "config")
    }
    parsed.getScheme match {
      case "https" =>
      case "http" =>
        if (!isLoopback(parsed.getHost))
          throw new RevealException(
            s"$name is http:// to a host that is not loopback: the vault is reached over https only; " +
              "plain http is accepted only to a loopback address with ARTIO_ALLOW_LOOPBACK_HTTP=1", 0, "config")
        if (!allowLoopbackHttp)
          throw new RevealException(
            s"$name is http:// to a loopback address: use https, or set ARTIO_ALLOW_LOOPBACK_HTTP=1 " +
              "for a development or test vault on this host", 0, "config")
        if (warned.add(name + " " + uri.trim))
          System.err.println(s"WARNING: $name is plain http:// to the loopback address ${parsed.getHost}, allowed by " +
            "ARTIO_ALLOW_LOOPBACK_HTTP=1: for a development or test vault on this host only, never production")
      case _ => throw new RevealException(s"$name must be https", 0, "config")
    }
    uri.trim.stripSuffix("/")
  }
}

object Protection {
  val VaultToken = "vault-token"
  val Encrypt = "encrypt"
}

/** What the vault checks the grant against. Never a value. */
case class RevealRequest(protection: String, purpose: String, column: String, dataClass: String)

/** Calls Artio Custody's /v1/reveal/detokenize and Artio Keyring's
  * /v1/reveal/decrypt, positionally, in batches. Fails closed: any refusal or
  * failure throws, and no value is ever passed through as if it were clear.
  *
  *   - null and empty values are not sent and come back as they went in;
  *   - each batch is deduplicated (by value, or by subject and value);
  *   - 429, 502, 503, 504 and connection failures are retried, at most four
  *     attempts within 90 seconds; every other status fails at once. */
class RevealClient(conf: RevealConf) {
  import RevealClient._

  private val http: HttpClient = {
    val b = HttpClient.newBuilder()
      .followRedirects(HttpClient.Redirect.NEVER)
      .connectTimeout(Duration.ofSeconds(math.min(conf.timeoutSeconds, 30).toLong))
    // The proxy rule's selector when the variables name a proxy; otherwise
    // the JVM's own (its -Dhttps.proxyHost, if any). Never the JVM's system
    // properties, which no other client here should inherit.
    ProxyEnv.selectorFor(conf).foreach(b.proxy)
    sslContext(conf).foreach(b.sslContext)
    b.build()
  }

  def reveal(req: RevealRequest, values: Array[String], subjects: Array[String]): Array[String] = {
    val out = values.clone()
    val positions = values.indices.filter(i => values(i) != null && values(i).nonEmpty)
    if (req.protection == Protection.Encrypt) {
      positions.find(i => subjects == null || subjects(i) == null || subjects(i).isEmpty).foreach { i =>
        throw new RevealException(
          s"column ${req.column}: row ${i + 1} has a value and no subject; it cannot be opened under anyone's key",
          0, "no-subject")
      }
    }
    var at = 0
    while (at < positions.length) {
      val chunk = positions.slice(at, at + conf.batch)
      // Distinct keys in first-seen order, and each position's index into them.
      val keys = new java.util.LinkedHashMap[(String, String), Integer]()
      val slot = chunk.map { i =>
        val k = (if (req.protection == Protection.Encrypt) subjects(i) else null, values(i))
        var s = keys.get(k)
        if (s == null) { s = keys.size(); keys.put(k, s) }
        s.intValue()
      }
      val distinct = new java.util.ArrayList[(String, String)](keys.keySet())
      val answered = send(req, distinct)
      chunk.indices.foreach(j => out(chunk(j)) = answered(slot(j)))
      at += conf.batch
    }
    out
  }

  private def send(req: RevealRequest, keys: java.util.List[(String, String)]): Array[String] = {
    val body: ObjectNode = Json.createObjectNode()
    body.put("purpose", req.purpose)
    body.put("column", req.column)
    body.put("class", req.dataClass)
    if (conf.queryId != null) body.put("query_id", conf.queryId)
    val path = if (req.protection == Protection.VaultToken) {
      val tokens = body.putArray("tokens")
      keys.forEach(k => tokens.add(k._2))
      "/v1/reveal/detokenize"
    } else {
      val subjects = body.putArray("subjects")
      val values = body.putArray("values")
      keys.forEach { k => subjects.add(k._1); values.add(k._2) }
      "/v1/reveal/decrypt"
    }
    val payload = Json.writeValueAsBytes(body)
    val url = URI.create(conf.endpoint(req.protection) + path)
    val deadline = System.nanoTime() + MaxElapsed.toNanos
    // The batch's own number, the same at each try: when the vault answered and
    // the answer did not arrive, the next try is not charged to the grant again.
    val number = UUID.randomUUID().toString
    var attempt = 0
    var lastFailure: String = "no attempt"
    while (attempt < MaxAttempts) {
      attempt += 1
      val token = identityToken()
      val request = HttpRequest.newBuilder(url)
        .timeout(Duration.ofSeconds(conf.timeoutSeconds.toLong))
        .header("Content-Type", "application/json")
        .header("Authorization", "Bearer " + token)
        .header(BatchHeader, number)
        .POST(HttpRequest.BodyPublishers.ofByteArray(payload))
        .build()
      var retryAfter = 0L
      try {
        val resp = http.send(request, HttpResponse.BodyHandlers.ofByteArray())
        val status = resp.statusCode()
        if (status == 200) return parse(resp.body(), keys.size(), req)
        val reason = reasonOf(resp.body())
        if (status >= 300 && status < 400)
          throw new RevealException(s"column ${req.column}: the vault answered a redirect, which is never followed", status, "redirect")
        if (!Retryable.contains(status))
          throw new RevealException(
            s"vault answered HTTP $status ($reason): reveal refused for column ${req.column}", status, reason)
        lastFailure = s"HTTP $status ($reason)"
        val ra = resp.headers().firstValue("Retry-After")
        if (ra.isPresent) retryAfter = try ra.get.trim.toLong * 1000 catch { case _: NumberFormatException => 0L }
      } catch {
        case e: RevealException => throw e
        case e: HttpTimeoutException => lastFailure = "timed out"
        case e: ConnectException => lastFailure = "vault unreachable: connection refused"
        case e: java.io.IOException => lastFailure = "vault unreachable: " + e.getClass.getSimpleName
      }
      val backoff = math.max(retryAfter, 250L << (attempt - 1))
      if (attempt >= MaxAttempts || System.nanoTime() + backoff * 1000000L > deadline)
        throw new RevealException(
          s"column ${req.column}: gave up after $attempt attempt(s): $lastFailure", 0, "unavailable")
      Thread.sleep(backoff)
    }
    throw new RevealException(s"column ${req.column}: $lastFailure", 0, "unavailable")
  }

  private def parse(raw: Array[Byte], want: Int, req: RevealRequest): Array[String] = {
    val node = try Json.readTree(raw) catch {
      case _: Exception => throw new RevealException(s"column ${req.column}: the vault's answer is not JSON", 200, "bad-answer")
    }
    val values = node.get("values")
    if (values == null || !values.isArray || values.size() != want)
      throw new RevealException(
        s"column ${req.column}: the vault answered ${if (values == null) 0 else values.size()} values for $want; " +
          "a short answer is never taken as complete", 200, "bad-answer")
    Array.tabulate(want) { i =>
      val v = values.get(i)
      if (v == null || v.isNull)
        throw new RevealException(s"column ${req.column}: the vault answered null at position $i", 200, "bad-answer")
      v.asText()
    }
  }

  private def identityToken(): String = {
    if (conf.tokenFile == null)
      throw new RevealException(
        "ARTIO_REVEAL_TOKEN_FILE is not set; a reveal is granted to a workload identity, and there is none to present",
        0, "config")
    val token = try new String(Files.readAllBytes(Paths.get(conf.tokenFile)), StandardCharsets.UTF_8).trim catch {
      case _: Exception => throw new RevealException("the workload identity token file cannot be read", 0, "config")
    }
    if (token.isEmpty) throw new RevealException("the workload identity token file is empty", 0, "config")
    token
  }

  private def reasonOf(raw: Array[Byte]): String =
    try Option(Json.readTree(raw).get("reason")).map(_.asText()).filter(_.matches("[a-z-]{1,40}")).getOrElse("-")
    catch { case _: Exception => "-" }
}

object RevealClient {
  val MaxAttempts = 4
  val BatchHeader = "X-Reveal-Batch"
  val MaxElapsed: Duration = Duration.ofSeconds(90)
  val Retryable: Set[Int] = Set(429, 502, 503, 504)
  private val Json = new ObjectMapper()

  /** One client per configuration per JVM, so the tasks of an executor share a
    * connection pool. */
  private val clients = new ConcurrentHashMap[RevealConf, RevealClient]()
  def apply(conf: RevealConf): RevealClient =
    clients.computeIfAbsent(conf, (c: RevealConf) => new RevealClient(c))

  private def sslContext(conf: RevealConf): Option[SSLContext] = {
    if (conf.caFile == null && conf.clientCert == null) return None
    val ctx = SSLContext.getInstance("TLS")
    val tms = Option(conf.caFile).map { ca =>
      val ks = KeyStore.getInstance(KeyStore.getDefaultType)
      ks.load(null, null)
      certificates(ca).zipWithIndex.foreach { case (c, i) => ks.setCertificateEntry(s"ca-$i", c) }
      val tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
      tmf.init(ks)
      tmf.getTrustManagers
    }.orNull
    val kms = Option(conf.clientCert).map { cert =>
      if (conf.clientKey == null)
        throw new RevealException("ARTIO_REVEAL_CLIENT_CERT needs ARTIO_REVEAL_CLIENT_KEY", 0, "config")
      val chain = certificates(cert)
      val key = privateKey(conf.clientKey, chain.head.getPublicKey.getAlgorithm)
      val ks = KeyStore.getInstance(KeyStore.getDefaultType)
      ks.load(null, null)
      val pass = new Array[Char](0)
      ks.setKeyEntry("client", key, pass, chain.map(c => c: java.security.cert.Certificate).toArray)
      val kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm)
      kmf.init(ks, pass)
      kmf.getKeyManagers
    }.orNull
    ctx.init(kms, tms, new SecureRandom())
    Some(ctx)
  }

  private def certificates(path: String): Seq[X509Certificate] = {
    val cf = CertificateFactory.getInstance("X.509")
    val in = new ByteArrayInputStream(Files.readAllBytes(Paths.get(path)))
    val out = Seq.newBuilder[X509Certificate]
    val it = cf.generateCertificates(in).iterator()
    while (it.hasNext) out += it.next().asInstanceOf[X509Certificate]
    val all = out.result()
    if (all.isEmpty) throw new RevealException(s"no certificate in $path", 0, "config")
    all
  }

  /** A PKCS#8 PEM key ("BEGIN PRIVATE KEY"). */
  private def privateKey(path: String, algorithm: String): java.security.PrivateKey = {
    val pem = new String(Files.readAllBytes(Paths.get(path)), StandardCharsets.US_ASCII)
    if (!pem.contains("BEGIN PRIVATE KEY"))
      throw new RevealException("ARTIO_REVEAL_CLIENT_KEY must be a PKCS#8 PEM key (BEGIN PRIVATE KEY)", 0, "config")
    val body = pem.split("\n").filterNot(_.startsWith("-----")).mkString
    KeyFactory.getInstance(algorithm).generatePrivate(new PKCS8EncodedKeySpec(Base64.getMimeDecoder.decode(body)))
  }
}
