# Contributing & development tracking

Every piece of development on this product is tracked in **Jira** and versioned in **Bitbucket** — the full Atlassian pair, so issue linking is native. Two repos live in the workspace: this product repo, and the runtime repo of pipeline JSONs the engine executes (per docs/pyspark/SPEC.md §7). Don't confuse the two. This engine now lives in `pyspark/` of the artio-etl repository, beside `artio-etl`; the schema it reads is the one in `../schemas/`, so a contract change is a change to both engines.

## Jira

- One **epic per milestone** (M1–M6 from docs/pyspark/SPEC.md §10); stories/tasks hang off their epic.
- Nothing gets built without an issue. Small fix → task; anything with design impact → story linked to the spec section it changes.
- Bulk-import starter issues from `docs/pyspark/jira-import.csv` (Jira → Settings → System → External System Import → CSV).

## Bitbucket

- Remote uses **SSH**: `git@bitbucket.org:<workspace>/etl-engine.git`.
- Default branch `main` is protected; all work goes through pull requests.
- **Branch naming carries the Jira key**: `feature/ETL-123-transform-registry`, `fix/ETL-207-scd2-closeout`. Jira and Bitbucket are natively integrated — branches, commits, and PRs containing the key auto-link to the issue (enable the DVCS/Atlassian link between your Jira and Bitbucket sites). That's what makes "every development tracked" automatic rather than a discipline problem.
- **Commit messages start with the Jira key**: `ETL-123: generate registry from spark catalog`. Smart commits (`ETL-123 #close`) work out of the box.
- **Every outside contribution is DCO-signed**: read Developer Certificate of Origin 1.1 at <https://developercertificate.org/> and use `git commit -s`. Maintainers must not merge a commit without a valid `Signed-off-by: Name <email>` trailer.
- PRs: reference the Jira key in the title; require the CI **dry-run gate** (Bitbucket Pipelines running engine validate + plan on a local driver) once M2 lands.

## Workflow summary

Jira issue → branch with key → DCO-signed commits with key → Bitbucket PR (dry-run CI gate) → merge → Jira transitions via smart commit or PR automation.
