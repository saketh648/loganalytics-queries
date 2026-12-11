# ADF Vault KV to AKV sync — AWS (protected/prod/AWS)

Two pipelines. Import child first, then parent. Publish child first, then parent.

## Files
- `sync-aws-to-akv.json` — parent. Lists secrets under `protected/prod/AWS`, reads each one, calls the child once per secret.
- `sync-one-aws-secret-to-akv.json` — child. One AKV secret per KV key, named `aws-<secret>-<key>`.
- `sync-kv-to-akv.json` — parent for `prod/moneymovement` (original).
- `sync-one-kv-secret-to-akv.json` — child for `prod/moneymovement` (original).

## AWS keys (default)
`["AccessKeyId","CreateDate","SecretAccessKey","Status","UserName"]`

AKV names created, e.g. for a Vault secret `myapp`:
- `aws-myapp-AccessKeyId`
- `aws-myapp-SecretAccessKey`
- `aws-myapp-CreateDate`
- `aws-myapp-Status`
- `aws-myapp-UserName`

## How change detection works
- Vault KV v2 `metadata.version` is compared with the AKV tag `vault_version`.
- Missing in AKV = NEW, version differs = UPDATED, version matches = skip.
- `get_akv_secret` failing with SecretNotFound is expected for a NEW secret — `if_new_or_updated` runs on Succeeded OR Failed.
- Run on a schedule (e.g. daily) on the parent only. The child is called by the parent, never scheduled alone.

## Parameters (parent)
- `vault_url`, `vault_namespace`, `role_id`, `approle_secret_id_name`, `akv_url`, `logic_app_url` — fill with your real values in ADF, not in this repo.
- `kv_mount` = `protected`, `kv_path` = `prod/AWS`
- `key_names_json` = AWS keys above
- `akv_name_prefix` = `aws-` (dash, not underscore - AKV rejects `_`)
- `send_email` = false by default; set true only after `logic_app_url` is filled in

AppRole (machine identity, human users cannot read `protected/`) needs list/read on `protected/metadata/prod/AWS` and read on `protected/data/prod/AWS/*`. Copy `vault_url`, `vault_namespace`, `role_id`, `approle_secret_id_name` and `akv_url` from your working prod protected Azure pipeline. Debug the parent only - debugging the child alone leaves `secret_name` empty and makes AKV names like `-Status`.

## ADF limits this design works around
- No `keys()` function in ADF pipeline expressions — the child loops over `key_names_json` instead.
- No nested ForEach in ADF — parent ForEach calls the child, child has its own ForEach.
- No nested IfCondition in ADF — `if_new_or_updated` alone checks key-exists AND new/updated.
- `json(...)[missing_key]` throws in ADF, `coalesce` does not help — the PUT value uses `if(contains(...), string(json(...)[item()]), '')`.
- Child is parallel (`isSequential=false`, batchCount 20) with no shared variables, so it does not take 30-40 minutes. Parent is still sequential.
