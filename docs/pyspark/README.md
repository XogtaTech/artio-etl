# docs/pyspark/

Design and development documentation of the PySpark engine (`../../pyspark/`), moved here from the engine's own repository. The Go engine's documents are the files one level up; its ADRs are in `../adr/` (0001-0003) and these are separate: the PySpark ADRs are numbered 0001-0008 in `adr/` here, and a reference to "ADR 0003" means whichever directory the reader is in.

- **SPEC.md** — the design/development specification: architecture, UI design, the pipeline JSON contract, schema discovery, engine execution semantics, Bitbucket integration, setup, and the milestone plan. Read this first.
- **IMPLEMENTATION_BLUEPRINT.md** — implementation-ready contracts, schema decisions, algorithms, interfaces, test matrices, and the file-by-file build order. Read this before writing production code.
- **jira-import.csv**, **COST_CONTROLS.md** — archive-only: the starter issue list and the cost-control design.
- **adr/** — architecture decision records for decisions that amend or clarify the blueprint.

Future design docs (UI mockup notes, transform vocabulary docs) also live here. Anything that explains *why* the system is shaped the way it is belongs in this folder; anything executable belongs elsewhere.


The schema these documents describe is `../../schemas/pipeline.schema.json`, now at version 1.11 and shared with the Go engine; where this folder says "1.5" or "the v1 contract", read `../../schemas/README.md` for what has been added since.
