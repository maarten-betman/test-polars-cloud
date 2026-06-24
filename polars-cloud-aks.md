# Polars Cloud / distributed engine on Azure AKS — pinned facts

> Verified June 2026 against pola.rs and docs.pola.rs. This product moved recently, so
> treat this file as authoritative over training-data assumptions. Where it conflicts
> with the **live getting-started guide at https://cloud.pola.rs**, trust the live guide
> and update this file.

## The key distinction (don't get this wrong)

There are two different things both loosely called "Polars Cloud":

1. **Managed Polars Cloud (serverless / BYOC)** — fully managed control plane that spins
   up compute in your cloud account. As of mid-2026 this is **AWS-only**. It is **not**
   the path for Azure.
2. **Polars distributed engine on Kubernetes (a.k.a. "Polars on-premises")** — you run
   the distributed scheduler + workers **inside your own Kubernetes cluster** via a Helm
   chart, authenticated against a Polars Cloud workspace. The launch post explicitly lists
   **Amazon EKS, Azure Kubernetes Service (AKS), Google GKE, and bare metal** as supported
   targets. **This is the Azure/AKS path.** It's BETA.

So: "deploy Polars Cloud on Azure AKS" = stand up an AKS cluster, then Helm-install the
Polars distributed engine into it, pointing it at a Polars Cloud workspace.

## Account / licensing

- Create an account and workspace at **https://cloud.pola.rs**.
- Create a **service account** in that workspace → you get a `clientId` and `clientSecret`,
  plus a `workspaceId`.
- Free tier (BETA): first **10,000 vCPU-hours / month** free, **1 concurrent cluster**,
  cluster up to **64 nodes / 1024 cores**. Good enough for a learning benchmark, including
  SF100 spot runs.

## Deploy via Helm

```bash
helm repo add polars-inc https://polars-inc.github.io/helm-charts
helm repo update

helm upgrade --install polars polars-inc/polars \
  --set license.onPrem.enabled=true \
  --set license.onPrem.workspaceId="$POLARS_WORKSPACE_ID" \
  --set license.onPrem.clientId="$POLARS_CLIENT_ID" \
  --set license.onPrem.clientSecret="$POLARS_CLIENT_SECRET" \
  --set scheduler.serviceAccount.name="$K8S_SA_NAME" \
  --set worker.serviceAccount.name="$K8S_SA_NAME"
  # ... + worker count / resources as needed
```

- `scheduler.serviceAccount.name` / `worker.serviceAccount.name` bind the pods to a
  Kubernetes service account. On AKS, federate that KSA to an Azure **user-assigned managed
  identity** via **Azure Workload Identity** so the engine reads ADLS without static keys.
  (This mirrors the EKS Pod Identity / GKE Workload Identity pattern in the docs; the AKS
  setup page is under docs.pola.rs → polars-on-premises → kubernetes → cloud-providers.)

## Storage access (ADLS Gen2)

- Grant the managed identity **Storage Blob Data Reader** (or Contributor if writing
  results) on the ADLS Gen2 account.
- Read in queries with the `abfss://` scheme:

```python
pl.scan_parquet("abfss://data@<account>.dfs.core.windows.net/tpch/sf10/lineitem/")
```

- Keep the storage account and the AKS cluster in the **same region** (West Europe) to
  avoid cross-region egress charges.

## Client usage

```python
import polars as pl
import polars_cloud as pc

ctx = pc.ClusterContext(compute_address="<scheduler-address>")  # from the deployed cluster

q = (
    pl.scan_parquet("abfss://data@<account>.dfs.core.windows.net/tpch/sf10/lineitem/")
      .filter(pl.col("l_shipdate") <= ...)
      .group_by(...)
      .agg(...)
)

result = q.remote(ctx).collect()   # executes on the AKS cluster, not locally
```

- The whole point: the **same** LazyFrame code runs locally (`.collect()`) or remotely
  (`.remote(ctx).collect()`). The benchmark exploits exactly this — share the query
  definitions between `run_polars_local.py` and `run_polars_cloud.py`.

## Known caveats (as of this writing)

- BETA: Helm value names and the `polars_cloud` client surface may shift. Pin the chart
  version you test with.
- Complex expressions may currently fall back to single-node execution in the distributed
  planner — note this if a query doesn't scale as expected.
- The `compute_address` / context-construction details are the most likely thing to have
  changed; confirm against the live getting-started guide.

## Sources

- Launch post (AKS/EKS/GKE/bare-metal, Helm command, free tier): pola.rs/posts/polars-distributed-available-on-kubernetes/
- On-premises Kubernetes getting started + Helm repo: docs.pola.rs/polars-on-premises/kubernetes/getting-started/
- Cloud-provider setup pattern (EKS/GKE pages; AKS analogous): docs.pola.rs/polars-on-premises/kubernetes/cloud-providers/
- FAQ (managed Polars Cloud is AWS-only): docs.pola.rs/polars-cloud/faq/
