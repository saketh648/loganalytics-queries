# ADLS Last Access Time Test (ADF)

Tests whether an ADF Copy read updates a file's `x-ms-last-access-time`
(LastAccessTime) in Azure Data Lake Storage Gen2 / Blob storage, when
**access time tracking is enabled** on the storage account
(Data management > Lifecycle management > Enable access tracking).

Flow: `Web_Before` (HEAD) -> `Copy_Read_File` (Binary copy) -> `Web_After` (HEAD)
-> compare before/after last-access timestamps.

## 1. Check HNS (hierarchical namespace) is enabled

ADLS Gen2 = storage account with hierarchical namespace enabled.

Portal: Storage account > **Overview** > look for
"HNS" / "Hierarchical namespace: Enabled" (also under Settings > Configuration
in some portal versions: "Enable hierarchical namespace").

Azure CLI:

```bash
az storage account show --name <storage_account> --resource-group <rg> --query isHnsEnabled
```

`true` = ADLS Gen2. `false` = plain Blob storage (last-access tracking still
works for block blobs, but it is not ADLS Gen2, and blob versioning rules
only apply there — versioning is not supported on HNS accounts).

## 2. Prerequisites

- Access time tracking enabled on the storage account (see above).
- ADF managed identity permissions:
  - **Storage Blob Data Reader** on the source container/account
    (needed for HEAD + Copy source read).
  - **Storage Blob Data Contributor** on the sink container
    (Copy writes the test file there; Reader is enough if sink already
    allows write another way — Contributor is the safe default).
- Pick a test file that has **not been read in the last 24 hours**.
  Only the first read in a 24-hour window updates LastAccessTime;
  repeat reads the same day do not move it. A file read earlier today
  will show no change and the test proves nothing.
- Small file preferred — Copy duplicates it to the sink folder.

## 3. Import into ADF (UI steps)

1. Linked service: create/select your ADLS Gen2 linked service using
   managed identity. `adf/ls_adls_gen2_TEMPLATE.json` is a template only —
   replace `<storage_account>` placeholder, or just use your existing
   linked service and rename the reference in the dataset to match.
   Dataset JSON references linked service name `ls_adls_gen2`;
   change it to your linked service name if different.
2. Dataset: Author > Datasets > + > Code view, paste
   `adf/ds_binary_adls_param.json`. It is a parameterized Binary dataset
   (parameters: container, folder, file).
3. Pipeline: Author > Pipelines > + > Code view, paste
   `adf/pl_test_last_access.json`.
4. Validate, then Debug / Trigger now with parameters:
   - `p_storage_account` — storage account name only, e.g. `mystorage`
   - `p_container` — source container/filesystem
   - `p_folder` — source folder path (no leading/trailing slash; empty if file is at container root — then adjust the Web URL expression to drop the extra `/`)
   - `p_file` — file name only
   - `p_sink_container` — sink container/filesystem
   - `p_sink_folder` — sink folder path

## 4. Interpret before/after

- Open `Web_Before` output and `Web_After` output in the pipeline run.
- Compare response header `x-ms-last-access-time`.
  - After > Before (moves to today): ADF read updated last-access. Pass.
  - Same value: file was probably already read within 24h, tracking is
    off, or the read did not count. Re-test next day with a fresh file.
  - Header missing: tracking not enabled, or file never accessed since
    tracking was enabled.
- Also useful headers: `x-ms-creation-time`, `Last-Modified`,
  `Content-Length`.
- Pipeline variables `v_before_access` / `v_after_access` are set from
  `activity('Web_Before').output.headers['x-ms-last-access-time']`
  (same for Web_After). Web activity output header access can vary by
  ADF version — if Set variable fails or is empty, ignore the variables
  and read the raw Web activity output headers directly; the HEAD
  responses are the evidence.

Note: HEAD / Get Blob Properties does **not** itself update
LastAccessTime. Only the Copy data read does. Get Metadata activity
cannot return last-access (only created/lastModified/size), which is
why this pipeline uses Web HEAD.

## 5. Caveats

- Granularity is 1 day: first read in 24h updates, later reads don't.
  Good for lifecycle tiering (e.g. daysAfterLastAccessTimeGreaterThan),
  not an exact audit of who read what, when.
- No user/business-function info in file metadata — that needs storage
  diagnostic logs + an inventory/owner mapping.
- Lifecycle policies tier/delete by last access; they do not compress.
  Compression needs a custom job.
- Delete the sink test copy after the run if not needed.
