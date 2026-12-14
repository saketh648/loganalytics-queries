# AKS to Azure Synapse connectivity (UMI)

Diagnostic notes for connecting an application running in AKS to Azure
Synapse SQL through a private endpoint, using a user-assigned managed
identity (UMI) for authentication.

## Endpoints

| Pool | Private endpoint target sub-resource | Hostname | Port |
| --- | --- | --- | --- |
| Dedicated SQL pool | `Sql` | `<workspace>.sql.azuresynapse.net` | 1433 |
| Serverless (Built-in) | `SqlOnDemand` | `<workspace>-ondemand.sql.azuresynapse.net` | 1433 |
| Workspace / pipelines / Spark | `Dev` | `<workspace>.dev.azuresynapse.net` | 443 |

Private DNS zones, linked to the AKS VNet:

- `privatelink.sql.azuresynapse.net` for `Sql` and `SqlOnDemand`
- `privatelink.dev.azuresynapse.net` for `Dev`

Use the FQDN in connection strings, not the private IP directly.

## Two different VNets

- **AKS app -> Synapse SQL** uses a customer private endpoint in your VNet.
  This is the path the application takes.
- **Synapse -> data sources** uses the Synapse Managed VNet with managed
  private endpoints (for example `synapse-ws-sql--<workspace>`). The AKS app
  cannot use those, and the Managed VNet cannot be peered or given your NSG.

## Diagnose in order

1. **DNS** — hostname resolves to the approved private endpoint IP.
   A `100.x` address can be correct if the PE subnet uses that range.
2. **TCP 1433** — run `synapse_dns_tcp_test.py` inside the AKS pod.
   - Success: gateway port is open, but this alone does not prove the
     full SQL handshake. Azure clients can be redirected from 1433 to a
     node port in 11000-11999, so egress must allow that range too.
   - Timeout: check NSG and AKS egress NetworkPolicy (see below).
   - ODBC `08001` error 26, handshake failure before login, with TCP 1433
     open: check redirect ports 11000-11999 first, then dedicated pool
     status (Online, not paused/resuming) and connection limits.
3. **UMI login** — only after TCP succeeds, run
   `synapse_umi_login_test.py` inside the AKS pod. A token failure means
   the pod is not receiving the UMI correctly. A
   `Login failed for user '<token-identified principal>'` error means the
   network path and identity work, and the UMI lacks a SQL user/role.
4. **Table read** — run `synapse_top5_reader_app.py` with `SYNAPSE_SERVER`,
   `SYNAPSE_DATABASE`, and `SYNAPSE_TABLE` set. It reads `SELECT TOP 5 *`
   from the table and displays the rows. `TOP 5` without `ORDER BY`
   returns any 5 rows. A permission-denied error at this stage means the
   UMI needs `db_datareader` (dedicated pool: `sp_addrolemember`) or a
   table-level `GRANT SELECT`.

## NSG rule (if TCP times out or handshake fails before login)

NSG is Azure VNet infrastructure: change it in the Azure Portal or the
network team's IaC, not in application code. If the AKS platform also has
an egress allowlist / NetworkPolicy in the deployment config, allow the
destination there too; neither layer overrides a deny in the other.

- Outbound on AKS node/pod subnet NSG: source = AKS subnet CIDR,
  destination = private endpoint subnet CIDR (or PE IP `/32`),
  TCP 1433 and 11000-11999, Allow, priority before any Deny rule.
  The 11000-11999 range is for the SQL redirect to the node hosting the
  database; proxy-only clients need only 1433, which is why a laptop can
  work while an AKS pod fails the handshake. Apply the same ports in any
  Azure Firewall network rule and Kubernetes NetworkPolicy egress
  (`port: 11000`, `endPort: 11999`).
- Inbound on the private endpoint subnet NSG: reverse direction, only
  effective if network policies are enabled on the PE subnet
  (VNet -> Subnets -> PE subnet -> Network Policy for Private Endpoints
  -> Network security groups). Add the Allow rule before enabling it.
- Do not edit the AKS-managed `aks-agentpool-...-nsg` in the `MC_...`
  resource group.

## UMI SQL permission

Dedicated SQL pool, run in the target database:

```sql
CREATE USER [<umi-name>] FROM EXTERNAL PROVIDER;
EXEC sp_addrolemember 'db_datareader', '<umi-name>';
-- add db_datawriter the same way only if the app writes
```

Note: dedicated SQL pool does not accept
`ALTER ROLE ... ADD MEMBER` (incorrect syntax near `ADD`); use
`sp_addrolemember` there. Serverless below does accept `ALTER ROLE`.

Serverless SQL pool, first in `master`, then in the target database:

```sql
-- in master
CREATE LOGIN [<umi-name>] FROM EXTERNAL PROVIDER;

-- in target database
CREATE USER [<umi-name>] FROM LOGIN [<umi-name>];
ALTER ROLE db_datareader ADD MEMBER [<umi-name>];
```

The pod must actually receive the UMI, for example through AKS Workload
Identity with the service account annotated with the UMI client ID, and the
app must request tokens for that identity.
