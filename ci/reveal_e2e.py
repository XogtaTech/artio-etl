"""Authorised reads end to end, against real Artio Custody and Artio Keyring.

Driven by ci/reveal-e2e.sh, which starts the two vaults from their own
sources with their documented commands. Three steps, each a subcommand:

  protect   make customers and protect them through the vaults' own APIs, as
            the extract does: card numbers through Custody's
            /v1/batch/tokenize, emails through Keyring's /v1/encrypt. Writes
            the protected rows (what a lake holds) and, apart, the clear
            truth the reveal is checked against.
  reveal    on the installed pyspark: read the protected rows and reveal them
            with the Artio reveal jar's SQL functions under a granted workload
            identity; check every value against the truth; check that a
            principal with no grant, a purpose the grant does not name and a
            request over the grant's ceiling are each refused and fail the
            query; check that an unreachable vault fails closed.
  lost      send a batch to each vault and hang up before its answer, as a
            network that breaks does; send it again under its number, and
            use up the grant: the lost batch was charged once.
  audit     read the vaults' logs: every reveal is one "reveal" line naming
            principal, purpose, column and counts; refusals are there too; no
            line carries a card number, an email or a ciphertext.

Only the standard library and pyspark. No Python UDF: the data is read with
Spark's CSV reader and revealed on the JVM.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import random
import socket
import sys
import time
import urllib.error
import urllib.request
from urllib.parse import urlsplit

ROWS = 2000


def _post(url, body, auth):
    request = urllib.request.Request(url, data=json.dumps(body).encode(), method="POST",
                                     headers={"Content-Type": "application/json", "Authorization": auth})
    with urllib.request.urlopen(request, timeout=60) as response:  # nosec B310 -- benchmark or CI script over its own generated tables  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected -- benchmark or CI script over its own generated tables
        return json.load(response)


def _luhn(body):
    total = 0
    for index, digit in enumerate(reversed(body)):
        value = int(digit) * (2 if index % 2 == 0 else 1)
        total += value - 9 if value > 9 else value
    return str((10 - total % 10) % 10)


def protect(args):
    random.seed(11)
    rows = []
    for i in range(1, ROWS + 1):
        body = "4" + "".join(random.choice("0123456789") for _ in range(14))
        email = "" if i % 250 == 0 else "customer{}@example.test".format(i)
        rows.append({"customer_id": str(i), "card_number": body + _luhn(body), "email": email})
    loader = open(args.loader_credential).read().strip()
    api = open(args.keyring_token).read().strip()
    tokens, sealed = [], []
    for at in range(0, ROWS, 1000):
        chunk = rows[at:at + 1000]
        tokens += _post(args.custody + "/v1/batch/tokenize", {"pans": [r["card_number"] for r in chunk]},
                        "Bearer " + loader)["tokens"]
        with_email = [r for r in chunk if r["email"]]
        answer = _post(args.keyring + "/v1/encrypt", {
            "dataset": "raw.customers", "subjects": ["customer:" + r["customer_id"] for r in with_email],
            "values": [r["email"] for r in with_email]}, api)["values"]
        it = iter(answer)
        sealed += [next(it) if r["email"] else "" for r in chunk]
    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, "protected.csv"), "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["customer_id", "card_number", "email"])
        for row, token, value in zip(rows, tokens, sealed):
            writer.writerow([row["customer_id"], token, value])
    with open(os.path.join(args.out, "truth.csv"), "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["customer_id", "card_number", "email"])
        for row in rows:
            writer.writerow([row["customer_id"], row["card_number"], row["email"]])
    assert all(len(t) == 16 for t in tokens) and all(v.startswith("enc:") for v in sealed if v)
    print("protected {} rows: {} tokens, {} sealed emails".format(ROWS, len(tokens), sum(1 for v in sealed if v)))


QUERY = (
    "SELECT customer_id, "
    "artio_detokenize(card_number, '{purpose}', 'raw.customers.card_number') AS card_number, "
    "artio_decrypt(email, concat('customer:', customer_id), '{purpose}', 'raw.customers.email', 'pii') AS email "
    "FROM customers"
)


CARD = "SELECT artio_detokenize(card_number, '{purpose}', 'raw.customers.card_number') AS v FROM customers"
EMAIL = ("SELECT artio_decrypt(email, concat('customer:', customer_id), '{purpose}', 'raw.customers.email', 'pii') "
         "AS v FROM customers")


def reveal(args):
    from pyspark.sql import SparkSession

    sys.path.insert(0, args.engine_src)
    from etl_engine.reveal.spark import EXTENSIONS, MARKER, register

    spark = (SparkSession.builder.master("local[2]").appName("reveal-e2e")
             .config("spark.ui.enabled", "false").config("spark.jars", args.jar)
             .config("spark.sql.extensions", EXTENSIONS).getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    label = "spark {}".format(spark.version)
    spark.read.csv(os.path.join(args.data, "protected.csv"), header=True, inferSchema=False) \
        .createOrReplaceTempView("customers")
    truth = {r["customer_id"]: (r["card_number"], r["email"]) for r in csv.DictReader(open(os.path.join(args.data, "truth.csv")))}

    def configure(token, custody=args.custody):
        register(spark, custody_uri=custody, keyring_uri=args.keyring, token_file=os.path.join(args.tokens, token),
                 query_id="e2e-" + spark.version + "-" + token, batch="500")

    def refused(token, purpose="chargeback", custody=args.custody, expect="", query=QUERY):
        configure(token, custody)
        try:
            spark.sql(query.format(purpose=purpose)).collect()
        except Exception as failure:  # noqa: BLE001
            text = str(failure)
            line = text[text.find(MARKER):].splitlines()[0] if MARKER in text else text.splitlines()[0]
            assert MARKER in text and expect in line, line
            assert not any(card in text for card, _ in list(truth.values())[:50]), "a card number in an error"
            print("{}: refused as expected: {}".format(label, line[:140]))
            return
        raise AssertionError("{}: {} was not refused".format(label, token))

    configure("reveal-demo.jwt")
    rows = spark.sql(QUERY.format(purpose="chargeback")).collect()
    ok = sum(1 for r in rows if truth[r.customer_id] == (r.card_number, r.email or ""))
    assert len(rows) == ROWS and ok == ROWS, (len(rows), ok)
    plan = spark.sql(QUERY.format(purpose="chargeback"))._jdf.queryExecution().executedPlan().toString()
    assert "RevealEval" in plan
    print("{}: revealed {} rows through the JVM functions, {} match the source".format(label, len(rows), ok))

    # Each column on its own, so each vault sees each refusal.
    for column in (CARD, EMAIL):
        refused("stranger.jwt", expect="no-grant", query=column)
        refused("reveal-demo.jwt", purpose="marketing", expect="purpose", query=column)
        refused("reveal-capped.jwt", expect="request-limit", query=column)
    refused("reveal-demo.jwt", custody="http://127.0.0.1:9", expect="gave up", query=CARD)
    spark.stop()


def lost(args):
    with open(os.path.join(args.data, "protected.csv")) as handle:
        rows = [row for row in csv.DictReader(handle) if row["email"]][:11]
    auth = "Bearer " + open(os.path.join(args.tokens, "reveal-lost.jwt")).read().strip()

    def custody(part):
        return {"purpose": "chargeback", "column": "raw.customers.card_number", "class": "pci",
                "tokens": [r["card_number"] for r in part]}

    def keyring(part):
        return {"purpose": "chargeback", "column": "raw.customers.email", "class": "pii",
                "subjects": ["customer:" + r["customer_id"] for r in part], "values": [r["email"] for r in part]}

    for base, path, body in ((args.custody, "/v1/reveal/detokenize", custody),
                             (args.keyring, "/v1/reveal/decrypt", keyring)):
        def ask(part, number):
            request = urllib.request.Request(base + path, data=json.dumps(body(part)).encode(), method="POST", headers={
                "Content-Type": "application/json", "Authorization": auth, "X-Reveal-Batch": number})
            try:
                with urllib.request.urlopen(request, timeout=30) as response:  # nosec B310 -- the vaults this script's driver started on 127.0.0.1  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected -- the vaults this script's driver started on 127.0.0.1
                    return response.status, len(json.load(response)["values"])
            except urllib.error.HTTPError as error:
                return error.code, json.load(error).get("reason")

        raw = json.dumps(body(rows[:6])).encode()
        where = urlsplit(base)
        with socket.create_connection((where.hostname, where.port), timeout=10) as link:
            link.sendall("POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nAuthorization: {}\r\n"
                         "X-Reveal-Batch: n-1\r\nContent-Length: {}\r\n\r\n".format(path, where.netloc, auth, len(raw)).encode() + raw)
            time.sleep(2)  # the vault has revealed and charged, and nobody reads it
        # The grant has 10. The 6 that were lost come, then 4 others, and then it is used up.
        for part, number, want in ((rows[:6], "n-1", (200, 6)), (rows[6:10], "n-2", (200, 4)), (rows[10:], "n-3", (403, "volume"))):
            got = ask(part, number)
            assert got == want, "{}: batch {}: {}, want {}".format(path, number, got, want)
        print("{}: a lost batch of 6 came at the second try, and the grant of 10 had 4 left".format(path))


def audit(args):
    import re

    truth = list(csv.DictReader(open(os.path.join(args.data, "truth.csv"))))
    protected = list(csv.DictReader(open(os.path.join(args.data, "protected.csv"))))
    for name in args.logs:
        lines = []
        for raw in open(name):
            try:
                event = json.loads(raw)
            except ValueError:
                continue
            if event.get("msg") == "reveal":
                lines.append(event)
        text = open(name).read()
        leaked = [r["card_number"] for r in truth if r["card_number"] in text] + \
                 [r["email"] for r in truth if r["email"] and r["email"] in text] + \
                 [r["email"] for r in protected if r["email"] and r["email"] in text]
        assert not leaked, "{}: {} values in the log".format(name, len(leaked))
        assert not re.search(r"\b4\d{15}\b", text), "{}: a card-shaped number in the log".format(name)
        allowed = [e for e in lines if e["outcome"] == "allowed"]
        refusals = sorted({e["reason"] for e in lines if e["outcome"] == "refused"})
        assert allowed and all(e["principal"] and e["purpose"] and e["column"] and e["returned"] for e in allowed)
        for reason in ("no-grant", "purpose", "request-limit"):
            assert reason in refusals, "{}: no {} refusal".format(name, reason)
        print("{}: {} reveal lines; allowed {} ({} values), refused {}; no value in the log".format(
            os.path.basename(name), len(lines), len(allowed), sum(e["returned"] for e in allowed), refusals))
        print("  e.g. " + json.dumps({k: allowed[0][k] for k in (
            "outcome", "principal", "purpose", "column", "class", "grant", "run_id", "query_id",
            "requested", "distinct", "returned")}))


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("protect")
    p.add_argument("--custody", required=True)
    p.add_argument("--keyring", required=True)
    p.add_argument("--loader-credential", required=True)
    p.add_argument("--keyring-token", required=True)
    p.add_argument("--out", required=True)
    r = sub.add_parser("reveal")
    r.add_argument("--custody", required=True)
    r.add_argument("--keyring", required=True)
    r.add_argument("--jar", required=True)
    r.add_argument("--data", required=True)
    r.add_argument("--tokens", required=True)
    r.add_argument("--engine-src", required=True)
    lo = sub.add_parser("lost")
    for name in ("--custody", "--keyring", "--data", "--tokens"):
        lo.add_argument(name, required=True)
    a = sub.add_parser("audit")
    a.add_argument("--data", required=True)
    a.add_argument("logs", nargs="+")
    args = parser.parse_args()
    {"protect": protect, "reveal": reveal, "lost": lost, "audit": audit}[args.command](args)


if __name__ == "__main__":
    main()
