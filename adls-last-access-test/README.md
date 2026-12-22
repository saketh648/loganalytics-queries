# ADLS Last Access Time Test (ADF)

Tests whether an ADF Copy read updates a file's `LastAccessTime`
in Azure Data Lake Storage Gen2 / Blob storage, when
**access time tracking is enabled** on the storage account
(Data management > Lifecycle management > Enable access tracking).

Flow: `Web_Before` (GET List Blobs) -> `Copy_Read_File` (Binary copy) ->
`Web_After` (GET List Blobs) -> compare before/after `<LastAccessTime>`
in the Web output body XML.

Note: ADF Web activity does **not** support HEAD method (`Invalid http head`).
That is why this uses GET List Blobs instead of HEAD / Get Blob Properties.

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
    (needed for List Blobs + Copy source read).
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

Web activities call List Blobs:

```text
GET https://<p_storage_account>.blob.core.windows.net/<p_container>?resttype=container&comp=list&prefix=<p_folder>/<p_file>
```

Authentication: Managed Identity, resource `https://storage.azure.com/`,
header `x-ms-version: 2021-06-08`. In ADF UI: Web activity > Settings >
Method **GET** (not HEAD), URL = expression above with pipeline
parameters, Authentication = Managed Identity, Resource =
`https://storage.azure.com/`, add header `x-ms-version` = `2021-06-08`.

- Open `Web_Before` output and `Web_After` output in the pipeline run.
- In output **body XML**, find your blob's `<Properties>` and compare:
  - `<LastAccessTime>...</LastAccessTime>` — main value
  - Also: `<Creation-Time>`, `<Last-Modified>`, `<Content-Length>`
  - After > Before (moves to today): ADF Copy read updated last-access. Pass.
  - Same value: file was probably already read within 24h, tracking is
    off, or the read did not count. Re-test next day with a fresh file.
  - `<LastAccessTime>` missing: tracking not enabled, or file never
    accessed since tracking was enabled.
  - Multiple `<Blob>` entries: prefix matched more than one file —
    check the `<Name>` matches `p_folder/p_file` exactly.

Note: List Blobs is a metadata operation and should **not** itself
update LastAccessTime. Only the Copy data read is the trigger.
Get Metadata activity cannot return last-access (only
created/lastModified/size), which is why this pipeline uses Web GET.

## 5. Caveats

- Granularity is 1 day: first read in 24h updates, later reads don't.
  Good for lifecycle tiering (e.g. daysAfterLastAccessTimeGreaterThan),
  not an exact audit of who read what, when.
- No user/business-function info in file metadata — that needs storage
  diagnostic logs + an inventory/owner mapping.
- Lifecycle policies tier/delete by last access; they do not compress.
  Compression needs a custom job.
- Delete the sink test copy after the run if not needed.

## 6. Who accessed it? Storage diagnostic logs

File metadata shows *when*, not *who*. To identify the process/identity
behind a LastAccessTime, use storage diagnostic logs.

Check logging is enabled: Storage account > **Monitoring** >
**Diagnostic settings** > blob service setting > category group **audit**
(Storage Read / Storage Write / Storage Delete) > **Send to Log Analytics
workspace**. If it is not enabled, past access cannot be identified —
only access after enabling. Do not change the setting without owner
approval; just check it.

Then open that Log Analytics workspace > **Logs** and run
[`logs/find_last_access_caller.kql`](logs/find_last_access_caller.kql).
Change the UTC time window to around the observed LastAccessTime, and
uncomment the `AccountName` filter if the workspace receives logs from
multiple storage accounts. Query the workspace for the **same storage
account** where the files were checked.

- This KQL is read-only and safe to run against production logs.
- Do **not** run the ADF test pipeline in production to investigate —
  the log query needs no pipeline.
- Interpret results:
  - `UserAgentHeader` usually names the client/process (ADF, Spark/
    Databricks, catalog scanner, backup, antivirus, etc.).
  - `RequesterObjectId` is the Entra user/service principal object ID —
    look it up in Microsoft Entra ID to name the identity.
  - `CallerIpAddress` + `AuthenticationType` help distinguish managed
    identity / service principal / account key / SAS access.
- Warning sign: many files in different folders with the **identical**
  LastAccessTime second suggests one scheduled batch/scan read them all.
  If a daily scanner does actual `GetBlob` reads of every file,
  LastAccessTime never ages, so inactivity-based lifecycle tiering
  (e.g. tier after 14/30 days) will never trigger. Identify and exclude
  or fix that scanner before relying on last-access for cleanup.
