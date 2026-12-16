# Bronze factory — scope and team handoff

## Scope (agreed 2026-12-16)
**We automate landing -> bronze for every team and every table. Teams take
care of everything after bronze (silver, gold, BI).**

We do NOT build or own silver/gold transformations. Sample silver/gold
scripts in this pack are examples for teams, not platform-owned pipelines.

## What we provide (platform / Saketh)
- Registry-driven bronze factory: one entry per source table, generated
  For-each job per tenant, same Auto Loader script for all tables.
- Idempotent ingestion: checkpoint per table, append-only bronze as-is,
  re-runs do not duplicate, one run at a time per tenant job.
- Bronze table per source: raw columns + `_tenant`, `_source_name`,
  `_source_file`, `_file_modified_at`, `_ingested_at`, `_rescued_data`.
- Schedule/file-arrival start (ADF cannot trigger Databricks), job runs as
  tenant SP, failure alerts, per-source freshness/rescued-row monitoring.
- Bronze SELECT grant to the team group (restrict/mask first if PII).

## What each team provides / owns
- ADF landing into ONLY their folder: `landing/<team>/incoming/<source>/`,
  immutable unique filenames, agreed format, marker/manifest last,
  never another team's folder, never overwrite a landed file.
- Registry entry per table (owner, format, SLA, PII flag) via reviewed change.
- Everything after bronze: silver cleaning/dedupe/quality, gold aggregates,
  BI. Prototype reading bronze with personal ID and writing
  `scratch.<user>__silver__<table>`; real silver/gold writes still run as SP
  jobs (personal IDs write scratch only). UI-built code cannot be promoted
  (no Git, no download) — production silver/gold code starts in VS Code/GitLab.
- Schema-change notice: dropped/renamed columns, format changes, late or
  corrected batches (land a new batch file, never overwrite).

## Handoff contract: bronze is ready when
- File landed in the correct incoming/<source>/ folder with marker, and
- Factory job run succeeded after that landing, and
- Bronze table shows the batch: check `_source_file` / `_ingested_at` and
  row count against the manifest, `_rescued_data` is null/expected.
After that point, data quality, dedupe, casts, joins, and gold definitions
are the team's responsibility. Bronze is raw and append-only: duplicates,
late corrections, and dirty values can exist in bronze by design; silver
must handle them.

## Onboarding a new table (checklist)
- [ ] ADF sink folder `landing/<team>/incoming/<source>/` created, sink path
      exactly matches registry landing_path
- [ ] Registry entry added and reviewed (owner, format, SLA, PII)
- [ ] Checkpoint path allocated: /Volumes/<catalog>/bronze/checkpoints/<team>/<source>/
- [ ] Bronze table name agreed: <catalog>.bronze.<source>
- [ ] Bronze SELECT grant to team group confirmed
- [ ] Test file landed in dev, factory run as SP, bronze rows + _source_file
      verified, re-run verified no duplicates
- [ ] Schedule/SLA tier set, alerts to eligible recipients, team notified
      bronze is live and silver/gold ownership starts with them

## Still needed to run a pilot
Pilot team + real source list/folders/formats, catalog/schema naming,
landing path format, tenant SP name, checkpoint volume, bronze SELECT
grants, file-arrival permission (else schedule).
