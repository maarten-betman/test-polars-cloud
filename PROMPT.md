# Claude Code brief — multi-engine query-engine benchmark (knowledge-dev)

Paste this whole file as your opening instruction to Claude Code in the repo. The
`infra/`, `notebooks/`, and `docs/` files already in this repo are accurate seeds —
**read `docs/polars-cloud-aks.md` before writing any Polars Cloud code**, because the
product changed recently and your training data is likely stale.

---

## 1. Goal & audience

Build a reproducible benchmark harness to compare four query engines on the same
workload, as a *learning* exercise for a platform-engineering team:

- **DuckDB** — single-node, local
- **Polars** — single-node, local (lazy/streaming engine)
- **Polars Cloud / distributed engine** — on **Azure AKS** (our own cluster, Helm-deployed)
- **Spark on Databricks** — notebook
- **Snowflake** — notebook / worksheet

The deliverable is not a published benchmark; it's a teaching artifact. Optimise for
**clarity, reproducibility, and honest methodology** over squeezing out the last
millisecond. Comment generously — the readers are strong in Python but newer to cloud.

## 2. Workload: TPC-H (a.k.a. PDS-H)

Use the standard **TPC-H** schema and its **22 queries**. Rationale: it's the lingua
franca for this kind of comparison, and two of our engines ship it natively (DuckDB's
`tpch` extension, Snowflake's `SNOWFLAKE_SAMPLE_DATA.TPCH_*`), which keeps generation
cheap and the SQL portable.

- **Scale factors:** make it a parameter. Default set `[1, 10]`; allow `100` for the
  distributed runs. SF1 ≈ 1 GB, SF10 ≈ 10 GB, SF100 ≈ 100 GB (raw).
- **Single source of truth for data:** generate TPC-H once with DuckDB
  (`INSTALL tpch; LOAD tpch; CALL dbgen(sf=<SF>);`), export each of the 8 tables to
  **Parquet**, and upload to **ADLS Gen2** (`abfss://data@<account>.dfs.core.windows.net/tpch/sf<SF>/<table>/`).
  Every engine that can should read *those same Parquet bytes* so the comparison is
  apples-to-apples.
- **Snowflake parity:** offer two modes — (a) quick baseline against built-in
  `SNOWFLAKE_SAMPLE_DATA.TPCH_SF<SF>`, and (b) parity mode that loads the same ADLS
  Parquet via an external stage into native tables. Default to (b) for the headline
  numbers; keep (a) as a one-liner.

## 3. Methodology — and the caveats that make this honest

Bake these into the harness and the README. They are the actual learning content:

1. **Warm vs cold.** Run each query N times (default 5). Report **median** and **min**;
   note run 1 separately (cold cache).
2. **Measure the whole query, including the Parquet scan**, ending at full result
   materialisation. For Polars/DuckDB lazy APIs, force execution (`.collect()`,
   `fetchall()`/Arrow) so you're not timing a query *plan*.
3. **Verify correctness, not just speed.** Compare each engine's result for a query
   against DuckDB's as the reference (sorted, with a float tolerance). A fast wrong
   answer is worthless. Record a pass/fail per query.
4. **Compute is not equalised across engines** — a laptop core, a Databricks worker, a
   Snowflake warehouse credit, and an AKS node are different units. Do **not** claim a
   controlled CPU-for-CPU result. Instead record, per run: engine, config
   (node/warehouse size + count), wall-clock, and **estimated cost** (see §6). Frame the
   output as "representative configurations + cost," which is what teams actually decide on.
5. **Single-node vs distributed is the headline lesson.** Expect DuckDB and local Polars
   to win at SF1/SF10 and the distributed engines (Polars-on-AKS, Spark, Snowflake) to
   earn their keep only at SF100+. Make the harness able to show this crossover.

## 4. Repo structure to produce

```
polars-bench/
├── infra/                  # Terraform (seeds provided — extend, don't rewrite from scratch)
├── benchmark/
│   ├── queries/            # tpch_q01.sql ... tpch_q22.sql  (one source of SQL truth)
│   ├── polars_queries.py   # the same 22 queries as Polars LazyFrame expressions
│   ├── gen_data.py         # DuckDB dbgen -> Parquet -> ADLS  (seed provided)
│   ├── harness.py          # timing/repeat/correctness/results model  (seed provided)
│   ├── run_duckdb.py
│   ├── run_polars_local.py
│   ├── run_polars_cloud.py # uses docs/polars-cloud-aks.md — read it first
│   └── results/            # parquet/csv of every run + a comparison notebook/plot
├── notebooks/              # Databricks + Snowflake (seeds provided)
└── docs/
    └── polars-cloud-aks.md # PINNED FACTS — authoritative, do not "correct" from memory
```

- Put the **22 SQL files** under `benchmark/queries/`. Generate the canonical TPC-H SQL
  (the public reference variants are fine). DuckDB and Snowflake run the SQL directly;
  Databricks runs the same SQL via Spark SQL.
- Re-implement the **same 22 queries as Polars LazyFrame expressions** in
  `polars_queries.py` (this is the most instructive part of the exercise — diffing SQL
  vs the Polars expression API). The local runner and the Cloud runner share these; the
  only difference is `.collect()` vs `.remote(ctx).collect()`.

## 5. Per-engine requirements

**DuckDB (`run_duckdb.py`)** — `pip install duckdb`. Read the Parquet from local disk
(and optionally from ADLS via the `azure` extension). Use a connection per run; time
`con.execute(sql).fetchall()` or `.arrow()`.

**Polars local (`run_polars_local.py`)** — `pip install polars`. `pl.scan_parquet(...)`
on local files, run the `polars_queries.py` expressions, `.collect(engine="streaming")`
where relevant. Capture peak memory (e.g. `tracemalloc` or `resource`).

**Polars Cloud on AKS (`run_polars_cloud.py`)** — **read `docs/polars-cloud-aks.md`
first.** Connect with `polars_cloud.ClusterContext`, point queries at the ADLS Parquet,
run with `lf.remote(ctx).collect()`. The infra (AKS + Helm + workload identity) is in
`infra/`. This is BETA — if the client API or Helm values differ from the doc, trust the
live getting-started guide at cloud.pola.rs over both the doc and your training data, and
note the discrepancy in a comment.

**Databricks (`notebooks/databricks_tpch.py`)** — importable notebook (seed provided).
Reads the same ADLS Parquet (or a Unity Catalog volume/external location), runs the 22
queries as Spark SQL, writes timings to a results table/Parquet. Parameterise SF and
cluster via widgets.

**Snowflake (`notebooks/snowflake_tpch.sql`)** — runnable worksheet (seed provided).
Creates warehouse/db/schema, external stage on the ADLS Parquet (parity mode) or uses the
sample DB (baseline), runs the 22 queries, captures elapsed from
`INFORMATION_SCHEMA.QUERY_HISTORY` / `RESULT_SCAN(LAST_QUERY_ID())`.

## 6. Results & reporting

- Every run appends a row to `benchmark/results/runs.parquet` with: `engine, sf, query,
  run_idx, wall_ms, rows, correct (bool), config, est_cost_usd, ts`.
- Cost estimates (rough, documented assumptions):
  - DuckDB / local Polars: free (note machine spec).
  - Polars-on-AKS: AKS node-pool VM $/hr × wall-time + Polars vCPU-hr (free tier: first
    10,000 vCPU-hr/month — see doc).
  - Databricks: DBU rate × cluster DBU/hr × time + underlying VM.
  - Snowflake: warehouse credits/hr × time × $/credit.
- Produce a comparison view (a small notebook or script): grouped bar chart of median
  wall-time per query per engine at a given SF, plus a cost-vs-latency scatter. A
  Markdown summary table in the README.

## 7. Guardrails — put these in the README and make them loud

- **Cost:** AKS node pools, Databricks clusters, and Snowflake warehouses all bill while
  running. Provide a `make destroy` / `terraform destroy` path and tell the user to run
  it. Default node pool to small; auto-scale to zero where possible.
- **Beta volatility:** Polars Cloud distributed-on-K8s is BETA; pin chart/image versions
  in Helm and call out that APIs may move.
- **Secrets:** no credentials in the repo. Service-account secrets, Snowflake creds, and
  Databricks tokens come from env vars / `terraform.tfvars` (gitignored) / a key vault.
  Add a `.gitignore` and a `.env.example`.
- **Reproducibility:** pin Python deps (`requirements.txt` or `uv`/`pyproject`), Terraform
  provider versions, and the TPC-H SF used for each result row.

## 8. First tasks for you (Claude Code), in order

1. Read `docs/polars-cloud-aks.md` and skim `infra/*.tf` and the two notebooks.
2. Scaffold `benchmark/` with `requirements.txt`, `.gitignore`, `.env.example`.
3. Generate the 22 TPC-H SQL files and the matching `polars_queries.py`.
4. Implement `gen_data.py`, `harness.py`, and the three Python runners.
5. Flesh out the Databricks and Snowflake notebooks to write into the shared results schema.
6. Extend the Terraform (storage container layout, node sizing var, optional Databricks
   workspace) and wire the Polars Helm release to workload identity.
7. Write the comparison/report step and a top-level README with run instructions + the
   methodology caveats from §3 and guardrails from §7.

Ask me before: choosing SF100 by default, adding a managed cloud service not listed here,
or anything that materially increases standing cloud cost.
