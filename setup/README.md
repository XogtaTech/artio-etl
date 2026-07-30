# setup/

**Environment-aware installer.** Run it wherever the platform should live; it detects where it's running and downloads/installs everything needed for that environment:

- Spark 4.2 runtime and required JARs — Cobrix (EBCDIC/copybook), Iceberg & Delta runtimes, JDBC drivers.
- The API service (control plane).
- The UI bundle (built React app).
- Configuration wiring: catalog endpoints (Polaris / Unity Catalog), Bitbucket repo + token config, connection store.

The same installer logic adapts per target — local dev box, on-prem server, cloud VM/cluster — choosing what to provision and how services are wired based on environment detection. Goal: a clean machine goes from nothing to "design → commit → run" with one setup invocation (spec §8, milestone M6).
