# connector-databricks

Install the matching `prokrust-databricks-crds` chart once per cluster.
Install one controller per System namespace. Set `controllerImage` and
`runtimeImage` to verified release references pinned by digest and set
`descriptorDigest` from the release. Enable System provider discovery and
include `databricks` in `connectors.discovery.providers`. Follow the
[System instructions for external evidence](https://github.com/prokrust-ai/helm-charts/blob/main/charts/prokrust-system/README.md#external-evidence).

## Bind a workspace

Adapt [binding.json](../../examples/binding.json) and supply it as an additional
values file. The example uses placeholder hosts and IDs. List the workspace in
`workspaceRbacBindings`. Add one entry under `providerConfig.bindings` per
approved read scope. Set `namespace` to the Kubernetes workspace namespace,
`connection` to the exact [connection spec](../../examples/retail.json) without
`placementTemplateRef`, and `storageHosts` to the exact result storage DNS names
used by the warehouse. Never place credentials or signed URLs in chart values.

Use separate workspaces for separate trust boundaries. Multiple connections in
one workspace use the same runtime ServiceAccount. Keep `protectRuntimeRoots`
enabled and use a dedicated `runtimeServiceAccountName` with workspace staging
access. Limit who can manage the account and its Secrets. A missing or ambiguous
binding prevents the runtime from starting.

For [service principal federation](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-federation-policy/),
configure the Databricks trust policy with your cluster's issuer, its discoverable
signing keys, the exact audience and the subject
`system:serviceaccount:<namespace>:<runtimeServiceAccountName>`. Set
`runtimeSourceTokenAudience` to that audience and include it in
`runtimeTokenAudiences`. The controller projects a rotating 900-second source
token. This audience applies to the provider installation. For a PAT-only
installation leave the source audience empty.

## Network and limits

Set `controllerApiServerEndpoints` to the Kubernetes API addresses and ports.
Runtime egress defaults to DNS only. Keep those DNS rules and allow staging
storage, staging identity endpoints, the approved Databricks host and the
approved SQL result storage hosts on TCP 443. Use a network provider with
DNS-aware policies or maintain approved IP ranges. Clients use verified HTTPS
without redirects or environment proxies. Verify the workspace permits
`EXTERNAL_LINKS`. The provider recognizes commercial S3, Azure Blob and DFS,
Google Cloud Storage, and regional Databricks result storage hosts such
as `us-west-2.storage.cloud.databricks.com`. Pin the full result hostname
returned by the workspace. Wildcards and automatic region expansion are
disabled. Never copy the signed URL into these values.

The default runtime permits two concurrent partitions per replica and two
concurrent control operations. Keep timeouts and query budgets aligned with
the warehouse. The connector stops polling a scan after at most 180 seconds.
