"""Authorised reads: protected values back to clear, under the vault's grant.

`spark` holds the pipeline step and the registration of the two Spark SQL
functions. The work itself, the vault client included, is the Artio reveal jar
(`jvm/reveal`), so no Python worker is involved. The design, grants and audit
are artio-ingest's ADR 0004.
"""
