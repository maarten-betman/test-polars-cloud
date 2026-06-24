# Databricks notebook source
# MAGIC %md
# MAGIC # TPC-H benchmark — Spark on Databricks
# MAGIC Reads the same ADLS Gen2 Parquet the other engines use, runs the 22 TPC-H queries
# MAGIC as Spark SQL, and writes per-query timings into the shared results schema.
# MAGIC
# MAGIC **Auth:** prefer a Unity Catalog external location / storage credential on the ADLS
# MAGIC account, or set the OAuth/`abfss` Spark configs below. Never paste keys into the notebook.

# COMMAND ----------

dbutils.widgets.text("sf", "10", "TPC-H scale factor")
dbutils.widgets.text("storage_account", "polarsbenchdata", "ADLS account")
dbutils.widgets.text("container", "data", "ADLS container")
dbutils.widgets.text("runs", "5", "Repeats per query")

SF        = dbutils.widgets.get("sf")
ACCOUNT   = dbutils.widgets.get("storage_account")
CONTAINER = dbutils.widgets.get("container")
RUNS      = int(dbutils.widgets.get("runs"))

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

# The 22 queries. Load from the repo's benchmark/queries/*.sql in CI; inlined here as a stub
# so the notebook is self-runnable. Claude Code: replace this dict with the canonical 22.
QUERIES = {
    "q01": """
        SELECT l_returnflag, l_linestatus,
               sum(l_quantity) AS sum_qty,
               sum(l_extendedprice) AS sum_base_price,
               sum(l_extendedprice*(1-l_discount)) AS sum_disc_price,
               sum(l_extendedprice*(1-l_discount)*(1+l_tax)) AS sum_charge,
               avg(l_quantity) AS avg_qty, avg(l_extendedprice) AS avg_price,
               avg(l_discount) AS avg_disc, count(*) AS count_order
        FROM lineitem
        WHERE l_shipdate <= date '1998-12-01' - interval '90' day
        GROUP BY l_returnflag, l_linestatus
        ORDER BY l_returnflag, l_linestatus
    """,
    # q02 ... q22 — Claude Code: fill from benchmark/queries/
}

# COMMAND ----------

import time

results = []
config = f"{spark.conf.get('spark.databricks.clusterUsageTags.clusterNodeType', 'unknown')}"

for qid, sql in QUERIES.items():
    for i in range(RUNS):
        t0 = time.perf_counter()
        df = spark.sql(sql)
        rows = df.count()          # force materialisation
        wall_ms = (time.perf_counter() - t0) * 1000
        results.append((("spark-databricks"), SF, qid, i, wall_ms, rows, None, config))
        print(f"{qid} run{i}: {wall_ms:8.1f} ms  rows={rows}")

# COMMAND ----------

from pyspark.sql import Row
cols = ["engine", "sf", "query", "run_idx", "wall_ms", "rows", "correct", "config"]
res_df = spark.createDataFrame([Row(**dict(zip(cols, r))) for r in results])

# Write into the shared results area on ADLS so the comparison step can pick it up.
(res_df.write.mode("append")
    .parquet(f"abfss://results@{ACCOUNT}.dfs.core.windows.net/runs/engine=spark-databricks/sf={SF}"))
res_df.display()
