# POC: landing -> bronze -> silver -> gold, SP-only writes

**Scope: we automate landing -> bronze for every team and every table.
From bronze, teams take care of silver/gold themselves.** Silver/gold
scripts here are samples for teams, not platform-owned pipelines.
See `BRONZE_FACTORY_HANDOFF.md` for the handoff contract.

Current constraints this POC is built for:
- Only the tenant Service Principal (SP) can read the external location / landing zone.
- Only the SP can create tables in bronze / silver / gold.
- Personal IDs can create tables in scratch only.
- Native Git is NOT enabled, UI download/export is disabled, UI edits to deployed
  notebooks are overwritten by the next bundle deploy.
- One read-only external location is the sole landing zone. ADF lands files from
  the current ADLS into the Databricks storage container, one folder per team.
  Landing is transient: pull promptly into bronze, do not store there.
- ADF cannot trigger anything in Databricks. Databricks jobs start by manual
  UI run (POC), file-arrival trigger, or schedule — never by ADF.
- 10 tenants share the workspace. Each team: bronze + silver + gold + one scratch.

## Core approach: same scripts, two modes, parameters only

Do NOT write one script for scratch and another for prod. Write one set of
scripts and switch identity + parameters:

| | POC / UI test mode | Real mode |
|---|---|---|
| Runs as | Your personal ID, in the UI | Tenant SP, as a job |
| Source | Synthetic sample table in scratch (`00_...`) | Your team's landing folder via external location |
| Writes to | `scratch.<user>__bronze__poc_orders` etc. | `bronze.poc_orders`, `silver.poc_orders`, `gold.poc_customer_summary` |
| Purpose | Prove logic cell by cell | Prove SP read + bronze/silver/gold writes end to end |

Code never hard-codes a schema. Every script takes widgets / job parameters:
`tenant`, `source_type` (`table` or `path`), `source_table`, `source_path`,
`source_format`, `bronze_table`, `silver_table`, `gold_table`.
Promotion changes parameters, not logic.

## Scripts, in order

1. `src/00_make_synthetic_sample_scratch.py` — personal ID, UI.
   Creates `scratch.<user>__raw__poc_orders` with a few duplicate / dirty rows,
   so silver cleaning is visible. Skip in real mode.
2. `src/01_bronze_ingest.py` — SP job in real mode.
   Reads ONLY your team's landing folder (`source_path`), adds
   `_tenant`, `_ingested_at`, `_source_path`, writes Delta to `bronze_table`.
   In POC mode it reads `source_table` instead, so you can test in scratch.
3. `src/02_silver_transform.py` — bronze -> silver.
   Casts types, trims, drops rows with no `order_id`, de-duplicates by
   `order_id` keeping the latest `updated_at`.
4. `src/03_gold_aggregate.py` — silver -> gold.
   One row per customer: order count, total amount, last order date.
5. `src/04_validate.py` — counts per layer, duplicate check in silver,
   silver total vs gold total reconciliation. Fail loudly if they differ.

POC writes use Delta `overwrite` so re-runs are idempotent for a demo.
Before production, decide per table: full overwrite, append by ingestion
date, or `MERGE` on the business key — do not silently append on every re-run.

## How every tenant should use Databricks

1. **Land data only through ADF, only in your folder.**
   Current ADLS -> ADF Copy sink -> `landing/<your-team>/...` in the Databricks
   storage container. The ADF sink path must exactly match the `source_path`
   the Databricks job reads. Never write to another team's folder.
   Folder access cannot be isolated by Azure RBAC (container level), so this
   discipline is the isolation — proper use is each tenant's responsibility.
2. **ADF cannot trigger Databricks — Databricks must start itself.**
   ADF's job ends when the file lands. The Databricks job then starts one of
   three ways, always with `run_as` = your tenant SP (the only identity that
   can read landing and write bronze/silver/gold; personal-ID runs fail there
   by design):
   - **POC / manual:** a user with CAN_RUN clicks Run now in the Workflows UI
     after ADF lands the file. Simplest way to prove the POC.
   - **File-arrival trigger (preferred if platform allows):** the job watches
     your team's landing folder and starts when a new file arrives. Test this
     in dev first — it must be enabled/allowed on the external location.
   - **Schedule (fallback that always works):** the job runs on a cron, e.g.
     hourly/daily after the known ADF landing window, and checks for new files.
   Because there is no ADF trigger, two rules become mandatory:
   - **Marker file:** ADF writes the data file(s) first and a small
     `_SUCCESS` / manifest file LAST (tenant, date, file name, row count).
     Databricks must only process a folder when the marker is present, never
     a half-written data file. Agree the marker name with the ADF team.
   - **Idempotency / no double-load:** a scheduled or file-arrival job can run
     twice, or run when nothing new landed. It must be safe to re-run:
     POC full-overwrite is fine for a demo snapshot, but real incremental
     loads need Auto Loader with a checkpoint, or a processed-files control
     table (file name + tenant + ingested_at + status, written by the SP),
     plus append/MERGE into bronze — never blind append on every run.
     Landing is transient, so do not rely on old files still being there
     on the next run to rebuild bronze by overwrite.
3. **UI is for scratch, parameters, and monitoring — not prod code.**
   UI users: explore in scratch (`scratch.<user>__<layer>__<table>`), run the
   deployed job with parameters, check job runs and bronze/silver/gold results.
   Do not edit a deployed notebook in the UI: no Git sync, no download, and
   the next bundle deploy overwrites it. UI-built code cannot be promoted.
4. **Production code starts in VS Code + GitLab, 1-2 deployers per team.**
   Everyone else stays UI-first. The deployer commits the scripts, deploys the
   bundle (`databricks bundle deploy -t dev`, then UAT, then prod via CI/CD),
   and the same code is promoted with only variables changing.
5. **One shared template, per-tenant config — do not fork the code 10 times.**
   All tenants use the same `01/02/03/04` scripts. Each tenant differs only in
   config: `tenant`, landing folder, catalog, bronze/silver/gold schema names,
   SP. See `tenant_config.example.yml`. Fix a bug once, every tenant gets it.
6. **Scratch discipline.**
   Name test tables `scratch.<user>__<layer>__<table>`, clean up after
   14-30 days, never copy full prod/PII data into shared scratch. Interactive
   testing cannot read landing, so test logic on the synthetic/sample table
   in scratch, then prove the real read once as an SP job in dev.
7. **Validate every run.**
   `04_validate.py` runs as the last job task. If bronze/silver/gold counts or
   totals do not reconcile, the job fails and the tenant investigates before
   downstream users consume gold.

## Run the POC

Scratch mode (personal ID, UI, proves logic):
- Run `00` with `scratch_table = scratch.<user>__raw__poc_orders`
- Run `01` with `source_type=table`, `source_table=scratch.<user>__raw__poc_orders`,
  `bronze_table=scratch.<user>__bronze__poc_orders`
- Run `02` -> `silver_table=scratch.<user>__silver__poc_orders`
- Run `03` -> `gold_table=scratch.<user>__gold__poc_customer_summary`
- Run `04` with the same three table names

Real mode (SP job, proves permissions + landing):
- ADF lands a sample file + `_SUCCESS`/manifest marker last in `landing/<your-team>/poc_orders/`
- Deploy the bundle with `resources/poc_medallion_job.yml`, `run_as` = tenant SP,
  `source_type=path`, `source_path=<external-location-path>/<your-team>/poc_orders/`,
  `bronze_table=<catalog>.bronze.poc_orders` (adjust to your naming),
  `silver_table=...silver.poc_orders`, `gold_table=...gold.poc_customer_summary`
- ADF will not start it: click Run now in the Workflows UI for the POC, then
  switch the same job to a file-arrival trigger or a schedule for real use.
  Check `04` validation output, then promote the identical bundle to UAT / IT / prod.

## Still to confirm before sharing with tenants
- Exact catalog + schema naming per team (e.g. `<team>_bronze` vs `bronze.<team>`)
- Exact landing folder names and external-location path format
- Per-tenant SP names, repo URL, bundle targets, CI approver
- File format per source (csv / parquet / json) and whether bronze is
  overwrite, append, or MERGE per table

## From the beginning: who does what at each step

1. ADF lands the file in `landing/<team>/incoming/...` and writes a
   `_SUCCESS`/manifest marker last. ADF cannot trigger Databricks.
2. Databricks job starts itself (manual Run now for POC, file-arrival trigger
   if allowed, otherwise schedule) and runs as the tenant SP.
3. SP reads the landing folder (only SP can) and creates/updates the bronze
   table as-is: raw columns unchanged, plus `_tenant`, `_ingested_at`,
   `_source_ref` metadata. No cleaning in bronze.
4. People MAY read bronze with their personal ID, if SELECT is granted to the
   team group. That grant must be requested explicitly; it is not automatic.
5. People prototype the silver transformation reading bronze and writing
   `scratch.<user>__silver__<table>` with their personal ID. They may NOT
   create the real silver table with a personal ID.
6. The SP job creates/updates real silver (clean, cast, dedupe, quality
   checks), then real gold (aggregate/reporting grain), then validates.
7. People/BI read silver/gold if SELECT is granted. Personal-ID writes stay
   in scratch only, at every layer.

Permission summary:
- Landing/external location: SP read; personal ID no read.
- Bronze: SP create/write; team personal IDs SELECT if granted.
- Silver/gold: SP create/write; team/BI SELECT if granted.
- Scratch: personal ID create/write; SP sample-copy may write there too.

Allowing personal IDs to write real silver/gold is NOT recommended: table
ownership sticks to a person (breaks when they leave, SP job may not be able
to alter/drop it), anyone can overwrite prod logic/data with no version
control (UI code is stranded: no Git, no download), and audit/reproducibility
are lost. Exceptions: scratch/POC tables, and a time-boxed emergency fix
with approval after which the SP recreates the table properly.

## What-if scenarios / exceptions to design for

Landing: no file, late file, partial file with no marker, duplicate file or
job re-run, same filename overwritten, file in the wrong team's folder,
empty/corrupt file, schema change (extra/missing/renamed column), multiple
files per load, file deleted from transient landing before the job runs.
Bronze: CSV types are all strings (cast in silver, do not infer blindly),
sensitive/PII columns readable in bronze if SELECT is granted (mask/tokenise
before granting, or restrict bronze SELECT), corrected/late/CDC records
(append vs overwrite vs MERGE must be decided per table), nested JSON.
Silver: duplicate business keys, null keys, cast failures, timezone/date
formats, joins to reference data, bad rows need quarantine not silent drop,
backfill/reprocess from bronze after a logic fix (bronze raw makes this
possible), table already exists owned by a user instead of the SP.
Gold: aggregation grain changes, late silver corrections, downstream BI
reading during an overwrite, row-level security for consumers.
Orchestration: job runs before marker arrives, two runs overlap, manual run
forgotten, file-arrival trigger not allowed on the external location,
schedule window misses a late ADF landing. Jobs must be idempotent and
must no-op or fail clearly when no new marked file is present.
People/process: user leaves owning tables, scratch name collisions between
developers, most work happening in prod, UI-built transformation cannot be
promoted (rebuild in VS Code/GitLab, deploy via bundle as SP).

## Automating landing -> bronze (recommended pattern)

Yes: one automated pipeline per tenant per source, using Auto Loader
(`src/01b_bronze_autoloader.py` + `resources/bronze_autoloader_job.yml`).
ADF still cannot trigger it, so the job starts itself: file-arrival trigger
on the tenant's incoming folder if platform allows, otherwise a schedule
(e.g. every 15-60 min) with Auto Loader `trigger(availableNow=True)` -
process everything landed, then stop. Continuous streaming is only worth
the always-on cost if the freshness SLA is minutes.

How idempotency works:
- Auto Loader checkpoint (in a Unity Catalog volume the SP can write - landing
  is read-only, checkpoint cannot live there) records every processed file.
  Re-running the job appends only new files; already-processed files are
  skipped, so no duplicate bronze rows.
- Job `max_concurrent_runs: 1` so two runs never process the folder at once.
- Filenames must be immutable and unique per batch
  (`<source>_<yyyymmdd>_<batch>.csv`). Never overwrite a landed file with
  corrected data under the same name - land a new batch file and let silver
  de-duplicate / take latest. Overwrite breaks file tracking.
- Bronze is append-only, as-is (CSV columns stay strings, cast in silver),
  plus `_tenant`, `_source_name`, `_source_file`, `_file_modified_at`,
  `_ingested_at`. `_rescued_data` captures schema mismatches - monitor it.
- Backfill/replay is an approved procedure only: deleting a checkpoint and
  re-running WILL duplicate bronze unless the affected batch/partition is
  deleted first. Never reset a checkpoint ad hoc.
- Fallback if Auto Loader / checkpoint volume is not allowed: scheduled
  `COPY INTO bronze FROM '<landing path>'` - Delta tracks loaded files, so
  re-runs skip them unless FORCE is used. Simpler, less schema control.

Regulation (how to govern 10 tenants doing this):
1. Registry first: every source is registered in `bronze_registry.example.yml`
   (tenant, source, landing path, format, bronze table, checkpoint, owner,
   SLA, PII flag). No registry entry + approved config change = no pipeline.
   Tenants never create ad-hoc bronze tables.
2. Isolation by construction: pipeline asserts tenant name is in the landing
   path and target is a bronze table; one pipeline per tenant/source, SP is
   that tenant's SP, checkpoint path is per tenant/source.
3. Landing contract: ADF writes to `landing/<team>/incoming/<source>/` only,
   data file first, marker/manifest last (or write to a temp prefix and move
   into incoming when complete), immutable filenames, agreed format.
4. Schema contract: `addNewColumns` for tolerant sources, `failOnNewColumns`
   for strict ones; dropped/renamed columns and `_rescued_data` spikes alert
   the owner. Schema changes are announced, never silent.
5. Access: SP writes bronze; team group gets SELECT on bronze only (restrict
   or mask first if PII). Personal IDs never write bronze/silver/gold.
6. Monitoring: job failure alerts to eligible recipients, freshness SLA per
   source, daily check of files processed / rows / rescued rows per tenant.
7. Retention: landing files stay until bronze success + agreed buffer, then
   storage lifecycle/ADF cleans them (Databricks cannot, landing is
   read-only). Checkpoint persists after landing files are deleted.
8. Change control: config/script changes go VS Code -> GitLab -> bundle
   deploy by the team deployer. No UI edits to the deployed pipeline.

### What if 100 files land at the same time?
Normal, and handled as ONE batch - not 100 jobs and not 100 tables.
- Same source/schema/folder: one Auto Loader job run processes all 100 files
  in parallel micro-batches, appends them to the one bronze table, and the
  checkpoint records each file individually. `_source_file` tells you which
  rows came from which file. Re-running processes none of them again.
- File-arrival/schedule does not start 100 runs: `max_concurrent_runs: 1`
  means one run at a time; files landing during a run are picked up by the
  next micro-batch or next run.
- Throttle bursts with `cloudFiles.maxFilesPerTrigger` (script parameter,
  default 1000) and/or `cloudFiles.maxBytesPerTrigger` so 100 large files
  cannot overload a small cluster. Remaining files wait safely in landing.
- 100 files from DIFFERENT sources/schemas must not share one folder or
  pipeline: separate subfolder + pipeline + bronze table per source,
  otherwise schemas collide into `_rescued_data` or failures.
- 100 tiny files is a small-file problem (overhead, many small Delta files).
  Fine at 100, painful at 100k. Prefer ADF coalescing to fewer, larger
  files (parquet, roughly 100-500 MB) and enable Delta auto-optimize /
  periodic OPTIMIZE on bronze.
- Partial landing is the real risk: if the job starts while ADF is still
  writing some of the 100, it can read incomplete files. ADF writes to a
  temp prefix and moves into `incoming/` when complete, or writes a
  manifest/marker last listing all 100 files; validate
  `COUNT(DISTINCT _source_file)` in bronze against the manifest count.
- No ordering guarantee across the 100 files. Bronze is append/as-is;
  silver decides latest record by business key + updated_at/batch, never by
  file arrival order.
- One corrupt/schema-different file among the 100: rows land in
  `_rescued_data` (addNewColumns) or the run fails (failOnNewColumns).
  Alert on rescued rows; fix by landing a corrected new batch file.

### Nested folders under incoming: how the table is created
- The table name does NOT come from the folder name. Config says
  `source_path=<team>/incoming/poc_orders/` and
  `bronze_table=<catalog>.bronze.poc_orders`; that mapping is the registry.
- First successful Auto Loader write creates that bronze Delta table with the
  schema inferred from the first files plus metadata columns. Later runs
  append and merge in new columns. No files landed = no table created.
  For regulated sources, pre-create bronze with approved DDL instead.
- Auto Loader reads RECURSIVELY under source_path. Nested files such as
  `incoming/poc_orders/2026/12/16/file1.csv` and
  `incoming/poc_orders/2026/12/17/file2.csv` are all read into the SAME
  bronze table. A new subfolder does NOT create a new table.
- Therefore never point a pipeline at `incoming/` itself: it would read
  every source nested under incoming and merge them into one table.
  One pipeline per leaf source folder: `incoming/<source>/...`.
- Hive-style nested folders (`year=2026/month=12/`) become partition columns
  in bronze. Plain date folders (`2026/12/16/`) do not; the date is only in
  `_source_file`, so silver must parse it if needed. Prefer key=value.
- Everything matching the format under the folder is read, including files
  already there on first run (`cloudFiles.includeExistingFiles=true`).
  Set it false to start only from new files. Use `pathGlobFilter`
  (e.g. `*.csv`) so marker/manifest files are not ingested as data, and keep
  ADF temp/partial folders outside the source folder.
- Same file content in two different nested paths = two different files to
  the checkpoint, loaded twice. Unique immutable paths prevent duplicates.

### One pipeline per table? Logical yes, physical grouping by tenant/SLA
- Logical rule: one Auto Loader stream per source folder -> one bronze table,
  with its own checkpoint and schema location. Streams/checkpoints cannot be
  shared across tables with different schemas, and one stream must never
  read a folder containing multiple sources.
- Physical rule: do NOT hand-write one job per table. Generate them from the
  registry config. Group small/standard tables into one tenant bronze job
  with one task per table (or a For-each task looping over registry entries,
  concurrency capped, e.g. 5), all running the same parameterized script.
- Separate job per table only when it earns it: different schedule/SLA,
  very large volume, criticality/failure isolation, or different owner.
  One table failing must not block unrelated tables in the same job - use
  independent tasks with no dependencies between sources.
- Silver/gold: one logical transformation per silver/gold table, grouped
  into a domain/tenant job by dependency and schedule. A gold table joining
  several silvers belongs in one job after those silver tasks.
- Exceptions: many files -> one table = one pipeline (normal). One file
  containing multiple entities -> one bronze raw table, split in silver.
  Same source name for two tenants = two pipelines (tenant isolation, own
  SP/checkpoint), even if the table name looks identical.

### Automating the whole team, all tables: bronze factory
Yes - bronze is the layer that can be fully automated for every table,
because it has no business transformation. Model:
1. Registry YAML in GitLab: one entry per source table for the team
   (see bronze_registry.example.yml). This is the only thing a team edits
   to onboard a new table, via PR/review.
2. `tools/generate_bronze_factory.py registry.yml --tenant <team>` validates
   regulation rules (tenant folder, incoming/<source>/ leaf, bronze target,
   no duplicate table/checkpoint/path, no placeholders) and emits
   sources_json. Tested with a sample registry.
3. One bronze factory job per tenant (`resources/bronze_factory_job.yml`):
   For-each task over sources_json, concurrency capped (e.g. 5 tables in
   parallel), each iteration runs the same 01b Auto Loader script for one
   table with its own checkpoint, as the tenant SP. Schedule it; ADF cannot
   trigger it. Critical sources can split into their own file-arrival job.
4. Onboarding a new table: ADF folder `incoming/<source>/` + registry entry
   + checkpoint volume path + bronze SELECT grant to team group + deploy.
   No new notebook, no new job.
Scaling rules: tier schedules by SLA (critical 15 min/file-arrival, standard
hourly, daily tables daily - do not run 500 tables every 5 minutes),
stagger tenant jobs, cap For-each concurrency, monitor per-source freshness
and rescued rows, one source failing must not block the rest.
Silver can be semi-automated from config (primary key, dedupe column, casts,
quality rules per table). Gold is business logic and stays custom per table.
Do not promise full silver/gold automation from the bronze factory.

### Marker / manifest: what is in it, and does the trigger look for it?
Recommended hybrid: registry is the authority, manifest is the signal.
- Manifest (landed LAST, one per batch) contains: tenant, source_name,
  bronze_table, batch_id, source_format, schema_version, landed_at,
  file list with row counts/sizes, total_files, total_rows.
  See manifest.example.json.
- Trigger/job looks for the manifest first: file-arrival trigger on a
  manifests folder if platform allows, otherwise the scheduled factory job
  scans for unprocessed manifests. No manifest = batch not complete, skip.
  Manifest present = load exactly the listed files into the bronze table,
  validate bronze file/row counts against the manifest, record batch_id as
  processed in a control table so the same manifest never loads twice.
- Do NOT trust the manifest alone to create/write any table it names.
  Validate it against the registry allowlist: tenant in manifest must match
  the landing folder tenant, bronze_table must match the registered table
  for that source, every file path must be inside that tenant's incoming
  folder, format must match the registered format. Mismatch = fail + alert,
  load nothing. This prevents a typo or wrong-team manifest writing into
  another tenant's bronze.
- Pure manifest-driven dynamic table creation (no registry) is possible but
  not recommended for 10 tenants: unapproved tables, typos creating junk
  tables, cross-tenant writes, no owner/SLA/PII review.
- Manifest enforcement is implemented in src/01c_bronze_manifest_load.py
  (manifest gate, registry validation, listed-files-only load, batch_id
  control table). See SETUP.md for the full POC setup and test steps.
