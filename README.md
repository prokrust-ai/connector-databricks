# Prokrust Databricks SQL connector

Read managed Delta tables in Unity Catalog using a Databricks SQL warehouse.
The provider supports connection probes, paginated browsing, schema inspection
and projected scans into Parquet with row lineage. It generates read-only SQL
and accepts no caller SQL, filters, arbitrary URLs or source writes.

## Connect a warehouse

1. Assign a dedicated principal to the workspace. Grant SQL access, **CAN USE**
   on the selected warehouse, **USE CATALOG**, **USE SCHEMA** and **SELECT**
   only for the intended tables. Check [Unity Catalog privileges](https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/privileges-reference).
2. Choose a credential mode. Set up the [controller and installer binding](charts/connector-databricks/README.md)
   before creating the connection. The runtime requires an exact binding
   for its Kubernetes namespace and connection spec, excluding placement.
3. Adapt [the federation example](examples/retail.json) or [the PAT example](examples/retail-pat.json)
   to match your workspace, SQL warehouse, catalog, schemas and principal.
   Apply the resulting resource in the approved namespace. Its spec is immutable.
4. Probe the connection and inspect a table. The probe checks catalog access and
   runs a small identity query. A stopped warehouse can start and incur charges.
   An initial cold start can exceed the probe timeout. Check the warehouse status
   and retry once it is running.

| Auth mode | Principal | Credentials |
| --- | --- | --- |
| `federation` | Service principal application UUID | Projected Kubernetes ServiceAccount token. Omit `credentialsSecretRef`. |
| `token` | Exact Databricks username or service principal application UUID | Same-namespace Secret with the single key `token`. The PAT must allow current-user lookup, Unity Catalog and SQL. |
| `oauthM2M` | Service principal application UUID | Same-namespace Secret with the single key `client-secret`. |

Prefer [workload identity federation](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-federation-exchange).
The runtime exchanges the projected token at the configured workspace and
requests the SQL and Unity Catalog scopes. For [client credentials](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m)
use a dedicated least-privilege principal. For a [PAT](https://docs.databricks.com/aws/en/dev-tools/auth/pat)
use a short expiry. Provision Secrets through the workspace secret manager.
Credentials are reloaded on each operation. A mode never falls back to another.
Keep source credentials separate from staging credentials and Prokrust API access.

## Choose a table

Use the v1 selector inside the Prokrust table definition.

```json
{"kind":"table","schema":"retail","table":"invoices"}
```

The browse parent is `{"kind":"schema","schema":"retail"}`. Follow the next
page token even when a page contains no eligible tables. The catalog is fixed
by the connection. Catalog, schema, table and column names are limited to
1–255 ASCII letters, digits, underscores or hyphens. Use exact catalog spelling.
A projection selects distinct top-level columns. Views, external tables,
streaming tables, arbitrary queries and nested data are outside this provider's scope.

## Scan behavior

The runtime submits a single fully qualified projection through
[Statement Execution](https://docs.databricks.com/api/statement-execution/v1/execute-statement)
and validates the table ID and selected fields before and after execution.
It checks the manifest for truncation, chunk order and totals. One statement
defines the snapshot of one table. Separate scans have independent snapshots.

A partition loads a fresh signed URL by statement ID and chunk index. The
storage client sends no workspace authorization. Pin each result hostname
in the installer binding, including any regional Databricks storage host. URLs, credentials and vendor
error bodies stay out of descriptors and logs. A replica can resume the same
result while the statement remains available and the connection's shared key
is unchanged. The provider caps reuse at ten minutes. An expired or changed
result requires a new plan.

Arrow streams preserve nullable strings, binary, booleans, dates, decimal
precision up to 38, UTC timestamps and timezone-free local timestamps at
microsecond resolution. Integers widen to signed 64-bit and floats to double.
Staged Parquet batches contain up to 8,192 rows. Lineage includes a stable
source ID and the zero-based row position within the statement.

The provider limits results to 8 GiB, 512 chunks, 64 MiB and ten million rows
per chunk, 4 MiB per metadata response and 64 KiB of snapshot metadata.
Compressed or dictionary-encoded Arrow IPC and unsupported types fail closed.
Authorization budgets cover requests, delivered bytes, rows and staged bytes.
Warehouse compute cost depends on the query. Set a warehouse timeout and
spending controls. A result byte limit cannot guarantee a billing cap.

Reads and OAuth exchanges retry transient errors up to three total attempts
within the operation budget. Long retry hints return to the caller. An expired
storage link can be renewed once. SQL submissions are never automatically
replayed. On an unknown submission outcome, check warehouse query history
before replanning. A pending statement is canceled on a poll failure or
timeout when the handle, request budget and time permit.

## Verify changes

Run `sh scripts/check.sh` with the pinned Rust toolchain, Go, Helm and Python
3.11 or newer. The suite checks admission, chart packaging, registry schemas,
credentials, local HTTPS exchanges, queued statements, retries, link renewal,
replica recovery and Arrow-to-Parquet output. It uses ephemeral test certificates.

For an offline round trip of the four public [UCI Retail files](https://github.com/prokrust-ai/datasets/tree/e78434217f72860a6c3c2ba698de0693d5b42c9a/uci-retail/v1),
point the optional test at a local datasets checkout.

```sh
PROKRUST_RETAIL_DIR=../datasets/uci-retail/v1 cargo test --locked --lib retail_arrow_round_trip -- --ignored --nocapture
```

For live qualification, use a test warehouse with a compute budget. Load the
four fixtures as managed Delta tables. Probe each configured mode and inspect
each table. Compare scans to the manifest and confirm 5,852 customers,
4,619 products, 36,594 invoices and 766,079 invoice lines. Verify a projection
and repeat chunk zero on a second replica after credential rotation.
