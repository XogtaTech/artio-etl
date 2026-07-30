# engine · metadata/

**Schema discovery** — the on-demand driver jobs that the API service launches when the UI needs column details (block expand → column panel):

- **Databases**: JDBC/ODBC metadata lookup for table mode; a zero-row probe of the user's query for sql mode (projected schema of the SELECT).
- **Files**: Cobrix parse of the copybook for EBCDIC; direct parse of user-supplied file layouts; schema extraction from self-describing formats (Avro/Parquet/ORC).

Returns `[{name, type}]` to the API. Design decision: these run as **on-demand Spark drivers** — spin up, resolve, exit. No long-running metadata service; discovery is a design-time operation where seconds of latency are fine.
