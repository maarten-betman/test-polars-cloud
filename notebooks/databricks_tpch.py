# Databricks notebook source
# MAGIC %md
# MAGIC # TPC-H benchmark — Spark on Databricks
# MAGIC Reads the same ADLS Gen2 Parquet the other engines use, runs the 22 TPC-H queries
# MAGIC as Spark SQL, and writes per-query timings into the **shared results schema** so the
# MAGIC comparison step can pool every engine together.
# MAGIC
# MAGIC **One source of SQL truth:** this notebook loads the canonical query text from the
# MAGIC repo's `benchmark/queries/tpch_q*.sql` (the same files DuckDB runs). The DuckDB date
# MAGIC arithmetic (`DATE '...' - INTERVAL '90' DAY`) is valid Spark SQL, so no per-engine
# MAGIC copy of the queries is needed. Run this notebook from inside a **Databricks Repo** so
# MAGIC the relative path resolves; otherwise set the `query_dir` widget to an absolute path.
# MAGIC
# MAGIC **Auth:** prefer a Unity Catalog external location / storage credential on the ADLS
# MAGIC account, or set the OAuth/`abfss` Spark configs below. Never paste keys into the notebook.

# COMMAND ----------

dbutils.widgets.text("sf", "10", "TPC-H scale factor")
dbutils.widgets.text("storage_account", "polarsbenchdata", "ADLS account")
dbutils.widgets.text("container", "data", "ADLS container")
dbutils.widgets.text("runs", "5", "Repeats per query")
dbutils.widgets.text("query_dir", "../benchmark/queries", "Path to tpch_q*.sql (repo-relative)")
dbutils.widgets.text("dbu_per_hr", "0.0", "Cluster DBU/hr (for cost estimate; 0 to skip)")
dbutils.widgets.text("usd_per_dbu", "0.55", "$/DBU for this workload tier")

SF        = int(dbutils.widgets.get("sf"))
ACCOUNT   = dbutils.widgets.get("storage_account")
CONTAINER = dbutils.widgets.get("container")
RUNS      = int(dbutils.widgets.get("runs"))
QUERY_DIR = dbutils.widgets.get("query_dir")
DBU_PER_HR  = float(dbutils.widgets.get("dbu_per_hr"))
USD_PER_DBU = float(dbutils.widgets.get("usd_per_dbu"))

BASE = f"abfss://{CONTAINER}@{ACCOUNT}.dfs.core.windows.net/tpch/sf{SF}"
print("Reading from", BASE)

# COMMAND ----------

# Register the 8 TPC-H tables as temp views over the Parquet. Apples-to-apples with the
# other engines: same bytes, no pre-loading into Delta (do that separately if you also want
# to measure a managed-table variant).
TABLES = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]
for t in TABLES:
    spark.read.parquet(f"{BASE}/{t}").createOrReplaceTempView(t)
    print("view:", t)

# COMMAND ----------

# Load the canonical 22 queries from the repo. Falls back to an inlined Q1 so the notebook
# is still self-runnable if the .sql files aren't reachable (e.g. not run from a Repo).
import os, glob

def load_queries(query_dir: str) -> dict:
    candidates = [query_dir, os.path.join(os.getcwd(), query_dir), os.path.abspath(query_dir)]
    for base in candidates:
        files = sorted(glob.glob(os.path.join(base, "tpch_q*.sql")))
        if files:
            print(f"loaded {len(files)} queries from {base}")
            return {os.path.basename(f).replace("tpch_", "").replace(".sql", ""):
                    open(f).read().strip().rstrip(";") for f in files}
    print("[warn] no .sql files found; using inlined Q1 stub only")
    return {"q01": """
        SELECT l_returnflag, l_linestatus,
               sum(l_quantity) AS sum_qty,
               sum(l_extendedprice) AS sum_base_price,
               sum(l_extendedprice*(1-l_discount)) AS sum_disc_price,
               sum(l_extendedprice*(1-l_discount)*(1+l_tax)) AS sum_charge,
               avg(l_quantity) AS avg_qty, avg(l_extendedprice) AS avg_price,
               avg(l_discount) AS avg_disc, count(*) AS count_order
        FROM lineitem
        WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY
        GROUP BY l_returnflag, l_linestatus
        ORDER BY l_returnflag, l_linestatus
    """}

QUERIES = load_queries(QUERY_DIR)

# COMMAND ----------

import time

# config string: capture the worker type + count so the cost/latency story is reproducible.
node_type = spark.conf.get("spark.databricks.clusterUsageTags.clusterNodeType", "unknown")
workers   = spark.conf.get("spark.databricks.clusterUsageTags.clusterWorkers", "?")
config = f"spark {spark.version}; databricks; {node_type} x{workers}"

def cost_for(wall_ms):
    # Rough: DBU/hr * $/DBU * wall-time. Underlying VM cost is on top (document separately).
    if DBU_PER_HR <= 0:
        return None
    return DBU_PER_HR * USD_PER_DBU * (wall_ms / 3_600_000.0)

results = []
ts = time.time()
for qid, sql in QUERIES.items():
    for i in range(RUNS):
        t0 = time.perf_counter()
        rows = spark.sql(sql).count()       # .count() forces full materialisation
        wall_ms = (time.perf_counter() - t0) * 1000
        # correct=None here: cross-engine correctness is judged offline against DuckDB.
        results.append(("spark-databricks", SF, qid, i, wall_ms, rows, None, config, cost_for(wall_ms), ts))
        print(f"{qid} run{i}: {wall_ms:8.1f} ms  rows={rows}")

# COMMAND ----------

from pyspark.sql import Row
# Shared results schema — identical columns to benchmark/results/runs.parquet.
cols = ["engine", "sf", "query", "run_idx", "wall_ms", "rows", "correct", "config", "est_cost_usd", "ts"]
res_df = spark.createDataFrame([Row(**dict(zip(cols, r))) for r in results])

# Write into the shared results area on ADLS so the comparison step can pick it up.
(res_df.write.mode("append")
    .parquet(f"abfss://results@{ACCOUNT}.dfs.core.windows.net/runs/engine=spark-databricks/sf={SF}"))
res_df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC **Cost reminder:** the cluster bills (DBU + underlying VM) for as long as it runs.
# MAGIC Set the cluster to auto-terminate, and prefer a job cluster over an all-purpose one
# MAGIC for unattended runs. See the README guardrails.
