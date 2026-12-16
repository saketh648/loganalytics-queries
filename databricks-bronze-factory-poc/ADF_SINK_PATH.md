# ADF sink path — landing to bronze

Reusable ADF pipeline lands every team's files into the Databricks landing
container. One pipeline, Binary datasets, no per-table datasets.
Binary copies file bytes as-is: CSV today, parquet tomorrow, JSON, manifest.

## Pipeline parameters

| Parameter | Type | Example |
|---|---|---|
| `p_team_folder` | String | `marketing_data_products` |
| `p_source_name` | String | `sample_flights` |
| `p_batch_id` | String | `20261216_001` |
| `p_data_file_pattern` | String | `*.csv` (parquet: `*.parquet`) |

## Dataset parameters

Source Binary dataset: `container`, `folderPath`, `fileName` — all String.
File path: container `@dataset().container`, directory `@dataset().folderPath`,
file name `@dataset().fileName`. Compression: None.

Sink Binary dataset: only `container` and `folderPath`. Do NOT add a
`fileName` parameter to the sink dataset and leave its file name box blank.
A sink fileName parameter makes ADF treat sink as a file, causing
"Binary copy does not support copying from folder to file" and
"No value provided for parameter fileName". Blank sink file name +
Preserve hierarchy = folder-to-folder copy keeping source file names.

## Sink folderPath expression (the fix)

Important: do NOT paste this expression inside the dataset definition.
ADF rejects `pipeline()` parameters inside a dataset. Dataset definition only
uses `@dataset().container`, `@dataset().folderPath`, `@dataset().fileName`.
Paste the expression below in the pipeline Copy activity, as the value passed
to the sink dataset's `folderPath` parameter. Landing at team root creates no
`incoming/` folder and the Databricks job finds nothing.

```text
@concat(pipeline().parameters.p_team_folder, '/incoming/', pipeline().parameters.p_source_name, '/batch_', pipeline().parameters.p_batch_id)
```

Resolves to:

```text
marketing_data_products/incoming/sample_flights/batch_20261216_001
```

ADF creates the folders automatically on copy. Do not pre-create `incoming`.

## Copy activities

1. `Copy_Data`
   - Source dataset: source container, folderPath = source folder,
     fileName = `@pipeline().parameters.p_data_file_pattern`
   - Sink dataset: landing container, folderPath = expression above
     (sink dataset has no fileName parameter at all)
   - Copy behavior: Preserve hierarchy, Recursive: checked
   - Wildcard belongs on source only, never sink file name
2. `Copy_Manifest`
   - Same datasets and sink folderPath expression
   - Source fileName = `_manifest.json`; sink has no fileName parameter
   - Dependency on Copy_Data: Succeeded — manifest lands last

## Manifest contract

```json
{
  "tenant": "marketing_data_products",
  "source_name": "sample_flights",
  "bronze_table": "<catalog>.bronze.sample_flights",
  "batch_id": "20261216_001",
  "source_format": "csv",
  "files": [
    {
      "path": "marketing_data_products/incoming/sample_flights/batch_20261216_001/sample_flights_001.csv",
      "row_count": 3
    }
  ],
  "total_files": 1,
  "total_rows": 3
}
```

Tenant must match team folder character-for-character (underscores, not hyphens).

## Databricks job parameters (set once, not per table)

| Parameter | Value |
|---|---|
| `landing_root` | `abfss://<container>@<account>.dfs.core.windows.net/` |
| `team_incoming_path` | `abfss://<container>@<account>.dfs.core.windows.net/marketing_data_products/incoming/` |
| `control_table` | `<catalog>.bronze._ingestion_control` |
| `allowed_bronze_tables` | `<catalog>.bronze.sample_flights` |

Table, format, and batch come from each manifest. Job runs as tenant SP,
max concurrent runs 1. ADF cannot trigger Databricks: manual run for POC,
then file-arrival trigger if allowed, otherwise schedule after ADF window.

## Verify after ADF run

```text
marketing_data_products/incoming/sample_flights/batch_20261216_001/sample_flights_001.csv
marketing_data_products/incoming/sample_flights/batch_20261216_001/_manifest.json
```

If files land at `marketing_data_products/` root instead, sink folderPath is
missing the `/incoming/<source>/batch_<id>` part. Fix expression and re-run.
Delete only test files from team root; leave existing team files alone.
