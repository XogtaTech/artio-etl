# services/

Backend services other than the Spark engine. Currently one:

- **api/** — the control-plane API the UI talks to (connections, schema discovery, Bitbucket, run manifests).

Future services (if any) get their own subfolder here; anything that executes pipelines belongs in `engine/`, not here.
