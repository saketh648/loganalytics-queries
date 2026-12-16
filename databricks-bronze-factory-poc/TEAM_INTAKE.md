# Bronze POC team intake (15-table team / 30-table team)

Send to each team. One row per table.

| # | source_name | bronze_table | format | frequency | approx rows/day | approx file size | PII? | owner email | ADF landing time |
|---|---|---|---|---|---|---|---|---|---|
| 1 | sample_flights | <catalog>.bronze.sample_flights | csv | daily | 10000 | 5 MB | No | owner@example.com | 06:00 ET |

Also confirm per team:
- Team folder name in landing: landing/<team>/incoming/
- Catalog and bronze schema name:
- Tenant SP name (job Run-as):
- Team group for bronze SELECT grant:
- Can ADF write _manifest.json last after each Copy? Yes/No
- Retention: how long files stay in landing after bronze load:

## Folder + manifest contract (same for both teams)
landing/<team>/incoming/<source_name>/batch_<yyyymmdd>_<seq>/
  <source_name>_<seq>.csv|parquet|json   (data first, immutable name)
  _manifest.json                          (LAST)

Manifest: tenant, source_name, bronze_table, batch_id, source_format,
schema_version, landed_at, files[{path,row_count,file_size_bytes}],
total_files, total_rows. Paths relative to landing root, inside
<team>/incoming/<source_name>/.

## Rollout order
1. Pilot: 15-table team, first 2 tables only, one job, manual run.
2. Validate load + re-run skip + no-manifest skip + bad-manifest isolation.
3. Onboard remaining 13 tables: ADF folder + manifest only, no code change.
   Set allowed_bronze_tables job parameter to the approved 15-table list.
4. Schedule pilot job (stagger vs other team), failure alert to owners.
5. Replicate same notebook/job for 30-table team: second job, its own
   incoming path, control table, allowed 30-table list, SP.
6. Total steady state: 2 pipelines/jobs, 45 tables. New table = intake row
   + ADF folder/manifest + add to allowed list. No new pipeline.
