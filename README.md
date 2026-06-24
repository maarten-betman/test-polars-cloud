# Multi-engine TPC-H benchmark harness

A reproducible harness to compare four query engines on the **same** TPC-H workload, built
as a **learning artifact** for a platform-engineering team. It is *not* a published
benchmark — it optimises for clarity, reproducibility, and honest methodology over winning
a milliseconds race.

Engines compared:

| Engine | Where it runs | Notes |
| --- | --- | --- |
| **DuckDB** | single-node, local | also the **correctness reference** |
| **Polars** | single-node, local | lazy / streaming engine |
| **Polars Cloud** (distributed) | **Azure AKS** (our own cluster, Helm-deployed) | BETA — see `docs/polars-cloud-aks.md` |
| **Spark** | Databricks notebook | reads the same Parquet |
| **Snowflake** | worksheet / Snowpark | sample-data baseline + ADLS parity mode |

The headline lesson the harness is built to show: **single-node engines (DuckDB, local
Polars) win at SF1/SF10; the distributed engines only earn their keep at SF100+.** The
harness can show that crossover.

---

## Repo layout

```
.
├── infra/                  # Terraform: ADLS Gen2 + AKS + workload identity + Polars Helm
├── benchmark/
│   ├── queries/            # tpch_q01.sql .. tpch_q22.sql  — the ONE source of SQL truth
│   ├── polars_queries.py   # the same 22 queries as Polars LazyFrame expressions
│   ├── config.py           # paths / env (local Parquet + abfss:// layout)
│   ├── gen_data.py         # DuckDB dbgen -> Parquet -> ADLS
│   ├── harness.py          # timing / repeat / correctness / results model
│   ├── reference.py        # DuckDB as the correctness oracle
│   ├── run_duckdb.py       # runner: DuckDB (reference)
│   ├── run_polars_local.py # runner: local Polars
│   ├── run_polars_cloud.py # runner: Polars distributed on AKS (shares polars_queries.py)
│   ├── compare.py          # charts + Markdown summary from the results
│   └── results/            # runs.parquet + generated plots (gitignored)
├── notebooks/              # databricks_tpch.py, snowflake_tpch.sql
├── docs/
│   └── polars-cloud-aks.md # PINNED FACTS for the Polars-on-AKS path — read before editing cloud code
├── Makefile                # make gen / duckdb / polars-local / compare / destroy
├── requirements.txt
└── .env.example
```

---

## Quickstart (local engines)

```bash
make install                       # pinned deps
make gen SF=1                      # generate TPC-H SF1 Parquet into ./data/sf1/<table>/
make duckdb SF=1                   # run the reference engine
make polars-local SF=1             # run local Polars (verified against DuckDB)
make polars-local SF=1 STREAMING=1 # ...with the streaming engine
make compare SF=1                  # bar chart + cost/latency scatter + Markdown table
```

Every run appends to `benchmark/results/runs.parquet`. `make compare` writes
`bar_median_sf<SF>.png`, `cost_latency_sf<SF>.png`, and `summary_sf<SF>.md`.

> **Data generation note:** `gen_data.py` uses DuckDB's built-in `tpch` extension. If that
> extension can't be downloaded in your environment, the standalone `tpchgen-cli` (in
> `requirements.txt`, commented) produces byte-identical Parquet — arrange it as
> `data/sf<SF>/<table>/<table>.parquet`.

## Cloud engines (cost-bearing — read the guardrails first)

1. **Provision infra** (ADLS Gen2 + AKS + workload identity):
   ```bash
   cd infra && terraform init && terraform apply       # this starts billing
   ```
2. **Generate + upload data** to ADLS:
   ```bash
   make gen SF=10 UPLOAD=1 ACCOUNT=$(cd infra && terraform output -raw storage_account)
   ```
3. **Polars Cloud on AKS** — sign up at https://cloud.pola.rs, create a service account,
   set `deploy_polars_helm=true` (or `helm install`, see `docs/polars-cloud-aks.md`), then:
   ```bash
   export POLARS_COMPUTE_ADDRESS=<scheduler-address>
   make polars-cloud SF=10
   ```
4. **Databricks**: import `notebooks/databricks_tpch.py` into a Repo, set the widgets, run.
5. **Snowflake**: run `notebooks/snowflake_tpch.sql` (baseline) / the parity + Snowpark
   cells (headline). It writes into `BENCH.TPCH.RUNS` with the shared schema.
6. **Tear it all down** when finished:
   ```bash
   make destroy        # terraform destroy — stops the AKS/ADLS billing
   ```

---

## Methodology — and the caveats that make this honest

These are the actual learning content. They are baked into the harness, not just the prose.

1. **Warm vs cold.** Each query runs N times (default 5). We report the **median** and
   **min** over warm runs and call out **run 0 (cold cache)** separately. See
   `harness.run_suite` and `compare.summarise`.
2. **We time the whole query, including the Parquet scan,** ending at full materialisation.
   The lazy engines are forced to execute: DuckDB via `.pl()`, Polars via `.collect()` —
   never a query *plan*.
3. **Correctness is checked, not assumed.** Every engine's result for a query is compared
   against **DuckDB's** answer for the same query over the same bytes (sorted, with a
   relative+absolute float tolerance). A fast wrong answer is worthless. The local Polars
   runner records a pass/fail per query; the notebook engines are verified offline against
   the same reference.
   - *Decimal footnote:* TPC-H money columns are `DECIMAL`. SQL engines do the arithmetic at
     a growing decimal scale; Polars' `Decimal` rounds intermediate products and drifts. We
     follow the official Polars TPC-H benchmark and do the money math in `Float64`
     (`cast_decimals_to_float`). This is documented, not silent.
4. **Compute is NOT equalised across engines.** A laptop core, a Databricks worker, a
   Snowflake credit, and an AKS node are different units — we do **not** claim a controlled
   CPU-for-CPU result. Instead every recorded run carries its `config` (node/warehouse size
   + count), `wall_ms`, and `est_cost_usd`. Read the output as **"representative
   configurations + cost,"** which is what teams actually decide on. The bar chart is
   **log-scale** for exactly this reason.
5. **Single-node vs distributed is the headline.** Expect DuckDB / local Polars to win at
   SF1–SF10 and the distributed engines to pull ahead only at SF100+. Vary `--sf` to see
   the crossover.

### The results schema

Every run — from every engine — appends a row with these columns
(`benchmark/results/runs.parquet`, and the notebooks' results tables):

```
engine, sf, query, run_idx, wall_ms, rows, correct, config, est_cost_usd, ts
```

### Cost estimates (rough, documented assumptions)

| Engine | Cost model |
| --- | --- |
| DuckDB / local Polars | **free** (machine spec recorded in `config`) |
| Polars on AKS | AKS worker VM `$/hr × nodes × wall-time`; Polars vCPU-hours are free within the BETA free tier (first 10,000 vCPU-hr/mo) |
| Databricks | `DBU/hr × $/DBU × wall-time` + underlying VM (set the widgets) |
| Snowflake | `credits/hr × $/credit × wall-time` (e.g. MEDIUM ≈ 4 credits/hr) |

These are deliberately rough and the assumptions live next to the code that uses them.

---

## ⚠️ Guardrails — read before touching the cloud

- **Cost.** AKS node pools, Databricks clusters, and Snowflake warehouses **all bill while
  running.** Defaults lean cheap: the AKS worker pool autoscales to **zero** when idle
  (`worker_min_count = 0`), the Snowflake warehouse uses `AUTO_SUSPEND` and the notebook
  ends with `SUSPEND`, and Databricks should auto-terminate. **Run `make destroy` when you
  are done.**
- **Beta volatility.** Polars Cloud distributed-on-Kubernetes is **BETA**. The Helm
  chart/image versions are meant to be **pinned** (`infra/polars.tf`), and the
  `polars_cloud` client surface (especially the `ClusterContext` / `compute_address` call)
  may move. `docs/polars-cloud-aks.md` is the pinned authority; the live guide at
  https://cloud.pola.rs wins over both — note discrepancies in a comment.
- **Secrets.** No credentials in the repo. Service-account secrets, Snowflake creds, and
  Databricks tokens come from env vars / `terraform.tfvars` (gitignored) / a key vault.
  Copy `.env.example` to `.env` (gitignored) for the local runners. ADLS access from the
  cloud engines uses **Azure Workload Identity** — no static keys.
- **Reproducibility.** Python deps are pinned (`requirements.txt`), Terraform providers are
  pinned (`infra/versions.tf`), and the TPC-H scale factor is recorded on every result row.

---

## Why TPC-H, and why these implementations

TPC-H (a.k.a. PDS-H) is the lingua franca for this comparison, and two engines ship it
natively (DuckDB's `tpch` extension, Snowflake's `SNOWFLAKE_SAMPLE_DATA.TPCH_*`). The most
instructive file in the repo is `benchmark/polars_queries.py`: the same 22 queries written
as Polars LazyFrame expressions. Diff a query there against its `benchmark/queries/*.sql`
sibling to see the SQL-vs-DataFrame-API translation — that diff is the point of the
exercise. The local and cloud Polars runners share those expressions verbatim; the only
difference is `.collect()` vs `.remote(ctx).collect()`.
