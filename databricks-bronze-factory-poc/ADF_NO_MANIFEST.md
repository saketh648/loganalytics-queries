# ADF pipeline — no-manifest landing to bronze

One reusable ADF pipeline. ADF lands data files, then an empty `_SUCCESS`
marker LAST. Databricks notebook `src/01e_bronze_no_manifest.py` discovers
`batch_<id>/_SUCCESS` folders and loads them. No manifest anywhere.

## Landing contract (every source, every time)

```text
<team>/incoming/<source>/batch_<batch_id>/<data files>
<team>/incoming/<source>/batch_<batch_id>/_SUCCESS
```

Example:

```text
special_projects/incoming/airports/batch_20261218_001/airports_001.csv
special_projects/incoming/airports/batch_20261218_001/_SUCCESS
```

- Same source path every run; new `batch_<id>` subfolder per run.
- Yesterday's batch folders can stay (notebook skips processed batches).
  Delete/archive after 7–30 days with a storage lifecycle policy.
- Never land flat with a fixed file name (`incoming/airports/airports.csv`
  overwritten daily) — no batch separation, unsafe to read while writing.
- One format per batch (all CSV, or all parquet, or all JSON).

## Pipeline parameters

| Parameter | Type | Example |
|---|---|---|
| `p_team_folder` | String | `special_projects` |
| `p_source_name` | String | `airports` |
| `p_source_container` | String | source container name |
| `p_source_folder` | String | folder in source container holding the files |
| `p_data_file_pattern` | String | `*.csv` (parquet: `*.parquet`) |
| `p_landing_container` | String | Databricks landing container name |

Batch ID is generated in the pipeline, never typed by hand. Add a pipeline
variable `v_batch_id` (String) and a **Set variable** activity first:

```text
@formatDateTime(utcNow(), 'yyyyMMdd_HHmmss')
```

Sink folder expression (used by both Copy activities, as the value passed
to the sink dataset's `folderPath` parameter — never inside the dataset):

```text
@concat(pipeline().parameters.p_team_folder, '/incoming/', pipeline().parameters.p_source_name, '/batch_', variables('v_batch_id'))
```

## Datasets (create once, reuse for all teams/tables)

Binary datasets only — copies bytes as-is, CSV/parquet/JSON all work.

1. `ds_binary_source` — parameters `container`, `folderPath`, `fileName`
   (all String). File path: container `@dataset().container`,
   directory `@dataset().folderPath`, file name `@dataset().fileName`.
   Compression: None.
2. `ds_binary_sink` — parameters `container`, `folderPath` ONLY.
   Do NOT add a `fileName` parameter; leave sink file name box blank.
   Blank sink file name + Preserve hierarchy = folder-to-folder copy
   keeping source file names. (A sink fileName causes
   "Binary copy does not support copying from folder to file".)

## Activities (in order)

### 1. Set_batch_id (Set variable)
- Variable: `v_batch_id`
- Value: `@formatDateTime(utcNow(), 'yyyyMMdd_HHmmss')`

### 2. Copy_Data (Copy activity)
- Source dataset `ds_binary_source`:
  - container: `@pipeline().parameters.p_source_container`
  - folderPath: `@pipeline().parameters.p_source_folder`
  - fileName: `@pipeline().parameters.p_data_file_pattern`
- Sink dataset `ds_binary_sink`:
  - container: `@pipeline().parameters.p_landing_container`
  - folderPath: sink folder expression above
- Copy behavior: **Preserve hierarchy**, Recursive: checked.
- Wildcard on source only, never on sink.

### 3. Copy_Success (Copy activity) — dependency on Copy_Data: Succeeded
Copies one pre-made empty `_SUCCESS` template file into the batch folder,
so the marker lands last and only if data copy succeeded.

One-time setup: create an empty file named `_SUCCESS` in a template folder,
e.g. `<source container>/_templates/_SUCCESS` (upload a 0-byte file once; source container, so no landing-container UI access needed).
- Source dataset `ds_binary_source`:
  - container: `@pipeline().parameters.p_source_container`
  - folderPath: `_templates`
  - fileName: `_SUCCESS`
- Sink dataset `ds_binary_sink`: same container + folderPath expression
  as Copy_Data.
- Copy behavior: Preserve hierarchy.

If Copy_Data fails, `_SUCCESS` never lands and Databricks loads nothing
for that batch. That is the safety gate replacing the manifest.

## Databricks job (set once per team, not per table)

Notebook: `01e_bronze_no_manifest.py`, Run as tenant SP,
max concurrent runs 1. ADF cannot trigger Databricks — manual run for POC,
then file-arrival trigger if platform allows, otherwise schedule after the
ADF landing window.

| Parameter | Value |
|---|---|
| `team_incoming_path` | `abfss://<container>@<account>.dfs.core.windows.net/special_projects/incoming/` |
| `bronze_schema` | `<catalog>.bronze` |
| `control_table` | `<catalog>.bronze._ingestion_control` |
| `allowed_sources` | `airports,sample_flights` (optional; empty = all) |
| `registry_json` | `[]` normally — only for non-standard locations, see below |

Bronze table is derived: `<catalog>.bronze.<source>`, auto-created on
first load. New table = ADF lands to a new `<source>` folder (+ add to
`allowed_sources` if used). No code change, no new pipeline.

## Source in a different location?

Standard path above needs no config. If a source must land elsewhere,
register it in the job's `registry_json` parameter (path = source folder,
`batch_<id>/_SUCCESS` folders inside it):

```json
[{"source":"airports",
  "path":"abfss://<container>@<account>.dfs.core.windows.net/other_path/airports/",
  "bronze_table":"<catalog>.bronze.airports"}]
```

Unregistered folders are ignored — notebook never guesses a table from a
random path.

## Verify

1. Run ADF pipeline (Debug) with `p_source_name=airports`, pattern `*.csv`.
2. Check landing: `.../incoming/airports/batch_<timestamp>/` contains the
   CSV(s) AND `_SUCCESS`.
3. Run Databricks job as SP. Expect `LOADED airports <batch>: N file(s)`.
4. Run job again. Expect `SKIP airports <batch>: already processed`,
   bronze row count unchanged.
5. Land same files again (new ADF run = new batch). Expect
   `SKIP ... identical content already loaded`.
