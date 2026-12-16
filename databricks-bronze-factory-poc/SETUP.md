# Bronze factory POC — detailed setup

Scope: **automate landing -> bronze for every team and every table.
From bronze, teams take care of silver/gold themselves.**

## 1. Architecture / flow

```
Current ADLS
  -> ADF Copy (team sink, only their folder, marker/manifest LAST)
  -> landing/<team>/incoming/<source>/batch_<id>/data files + _manifest.json
  -> Databricks bronze factory job starts itself
       (schedule, or file-arrival trigger on manifest folder if allowed;
        ADF cannot trigger Databricks)
  -> job runs as tenant Service Principal (SP), For-each over registry tables
  -> per table: find manifests, validate vs registry, load listed files only
  -> bronze.<source> (raw as-is, append-only, _batch_id/_source_file metadata)
  -> control table bronze._ingestion_control records batch SUCCESS
  -> HANDOFF: team reads bronze (SELECT grant), builds silver/gold
```

Two ingestion variants are included; pick one per source, do not run both
on the same table:
- **Manifest-driven (recommended POC):** `src/01c_bronze_manifest_load.py` +
  `resources/bronze_manifest_factory_job.yml`. Trigger/job looks for the
  manifest first; no manifest = load nothing; idempotent by batch_id.
- **Auto Loader:** `src/01b_bronze_autoloader.py` +
  `resources/bronze_factory_job.yml`. Checkpoint tracks processed files;
  needs a writable checkpoint volume. Best for high file volume.

## 2. Prerequisites / platform asks

1. Tenant SP: read on the external location (landing), CREATE/MODIFY on
   bronze schema, run-as identity for the factory job. Personal IDs have
   no landing read and write scratch only.
2. Bronze schema per team + SELECT grant on bronze to the team group
   (restrict/mask first if PII). Example, adjust names:
   `GRANT USE CATALOG ON CATALOG <catalog> TO <team_group>;`
   `GRANT USE SCHEMA, SELECT ON SCHEMA <catalog>.bronze TO <team_group>;`
3. Writable checkpoint volume (Auto Loader variant only):
   `/Volumes/<catalog>/bronze/checkpoints/<team>/<source>/`, SP write.
   Landing is read-only; checkpoints cannot live there.
4. File-arrival trigger permission on the external location (optional;
   schedule works without it).
5. Local tools for the 1-2 deployers per team: VS Code, Git, Databricks CLI.
   Everyone else stays UI-first: scratch exploration, job run/monitor,
   reading bronze. UI edits to deployed notebooks are overwritten by the
   next deploy; UI download/export is disabled, so UI code cannot be
   promoted — production code starts in VS Code/Git.

## 3. Folder and file contract (ADF side)

```
landing/
  <team>/
    incoming/
      <source>/                      <- one leaf folder per source table
        batch_20261216_001/
          sample_flights_001.csv     <- immutable, unique per batch
          sample_flights_002.csv
          _manifest.json             <- landed LAST
```
Rules: only your team's folder; never point a pipeline at `incoming/`
itself (sources would merge into one table); nested subfolders are read
recursively into the same bronze table; never overwrite a landed file
(corrected data = new batch); CSV = header row, comma delimiter, columns
stay strings in bronze (cast in silver); marker/manifest is never ingested
as data.

Manifest fields (see `manifest.example.json`, `sample_data/_manifest.json`):
tenant, source_name, bronze_table, batch_id, source_format,
schema_version, landed_at, files[{path,row_count,file_size_bytes}],
total_files, total_rows. The manifest is validated against the registry:
tenant/source/bronze_table/format must match, every file path must be inside
`landing/<tenant>/incoming/<source>/`. Mismatch = load nothing, alert owner.
Never trust a manifest alone to write any table it names.

## 4. Registry (authority for what may load)

Copy `bronze_registry.sample.yml` to your team's registry and replace
team_a/main/owner with real values. One entry per source table.
Generate the factory job inputs and validate regulation rules:

```bash
python3 tools/generate_bronze_factory.py bronze_registry.sample.yml \
  --tenant team_a \
  --landing-root "abfss://<container>@<storage-account>.dfs.core.windows.net"
```

Output JSON is the `sources_json` bundle variable / job parameter.
Generator rejects: missing fields, placeholders, wrong tenant folder,
non-leaf incoming path, non-bronze target, duplicate table/checkpoint/path.

## 5. Deploy (deployer only)

1. Fill `databricks.yml`: dev/prod workspace hosts, tenant, prod SP.
2. Set `sources_json` from step 4 (bundle variable override or job parameter).
3. Validate, then deploy to dev:
   `databricks bundle validate -t dev`
   `databricks bundle deploy -t dev`
4. Land the sample batch in dev landing:
   `team_a/incoming/sample_flights/batch_20261216_001/sample_flights_001.csv`
   plus `_manifest.json` last (samples in `sample_data/`; fix tenant/table/
   paths in the manifest to match your registry exactly).
5. Run the job manually in dev (Workflows UI, Run now). It must run as SP.
6. Promote the identical bundle to UAT/IT/prod via CI/CD after dev passes.
   No manual laptop deploy to prod, no UI edits in prod.

## 6. Validate the POC

```sql
SELECT _batch_id, _source_file, COUNT(*) AS rows
FROM main.bronze.sample_flights GROUP BY ALL;
SELECT * FROM main.bronze._ingestion_control ORDER BY processed_at DESC;
```
Expected for the sample: 3 rows, batch 20261216_001, one SUCCESS control row.
Then run the job again with no new files: expected SKIP / no new rows.
Land a second batch with a new batch_id and manifest: expected append only
the new batch. Land data with no manifest: expected load nothing.

## 7. Schedule / trigger

- POC: manual Run now.
- Real: schedule after the ADF landing window (e.g. every 30 min), tier by
  SLA — critical 15 min/file-arrival in its own job, standard hourly,
  daily tables daily. Stagger tenant jobs; cap For-each concurrency (5).
- `max_concurrent_runs: 1` per tenant job. One source failing must not block
  other sources; alert the source owner.

## 8. Onboarding a new table

ADF folder `incoming/<source>/` + registry entry (reviewed) + checkpoint
path (Auto Loader) + bronze SELECT grant + regenerate sources_json +
redeploy + dev test file/manifest + verify bronze and re-run idempotency.
No new code, no new job.

## 9. Troubleshooting

| Symptom | Likely cause |
|---|---|
| Nothing loaded | No manifest, manifest name not `_manifest.json`, job schedule not yet run, source not in registry |
| Manifest mismatch error | Tenant/source/bronze_table/format in manifest differs from registry, or file path outside tenant folder |
| File ignored | Extension does not match format/glob (e.g. `.cav` instead of `.csv`), file in wrong team's folder |
| Duplicate rows | Same batch landed under a new batch_id, checkpoint reset, or both manifest and Auto Loader variants run on one table |
| Permission error | Job not running as SP, SP lacks landing read or bronze write, checkpoint volume not writable |
| Schema/rescued rows | Source column changed; check `_rescued_data`, announce schema change, land corrected new batch |

## 10. Production hardening checklist

- Pre-create regulated bronze tables with approved DDL instead of inference.
- Freshness SLA + rescued-row + row-count reconciliation alerts per source.
- Landing retention: keep files until bronze success + buffer, then storage
  lifecycle cleanup (Databricks cannot delete from read-only landing).
- Checkpoint/control-table backup and approved replay procedure only.
- PII classification per source; restrict bronze SELECT where needed.
- CI/CD approval for registry changes; registry is code.
