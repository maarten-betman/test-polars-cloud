-- =====================================================================
-- TPC-H benchmark — Snowflake
-- Runnable as a Snowsight worksheet, or paste cells into a Snowflake Notebook.
-- Two modes:
--   (A) BASELINE  -> built-in SNOWFLAKE_SAMPLE_DATA.TPCH_SF<N>  (zero setup)
--   (B) PARITY    -> load the SAME ADLS Parquet the other engines read, via external stage
-- Default headline numbers come from PARITY. Secrets via a STORAGE INTEGRATION, never inline.
--
-- HOW THIS FILE IS ORGANISED
--   1. Compute + namespaces setup.
--   2. MODE A: a single Q1-against-sample-data example (sanity check, no loading).
--   3. MODE B: external stage + load all 8 TPC-H tables from ADLS Parquet.
--   4. RUNS results table (shared schema — every engine appends here).
--   5. Snowpark Python cell: loops all 22 queries, times them, writes to RUNS.
--   6. Suspend the warehouse at the end so you stop paying for idle compute.
--
-- DATE ARITHMETIC NOTE (for readers coming from the DuckDB query files):
--   The canonical queries in benchmark/queries/tpch_q*.sql use DuckDB-style
--   `DATE '...' + INTERVAL 'n' UNIT`. Snowflake does not accept that form, so
--   every such expression below is rewritten with DATEADD(unit, n, date), e.g.
--     DuckDB:   DATE '1998-12-01' - INTERVAL '90' DAY
--     Snowflake: DATEADD(day, -90, DATE '1998-12-01')
--   Substitution constants, ORDER BY and LIMIT are preserved verbatim.
-- =====================================================================


-- ---------------------------------------------------------------------
-- 1. Compute + namespaces
-- ---------------------------------------------------------------------
CREATE WAREHOUSE IF NOT EXISTS BENCH_WH
  WAREHOUSE_SIZE = 'MEDIUM'        -- vary this to study the cost/latency trade-off
  AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE;
USE WAREHOUSE BENCH_WH;

CREATE DATABASE IF NOT EXISTS BENCH;
CREATE SCHEMA   IF NOT EXISTS BENCH.TPCH;
USE SCHEMA BENCH.TPCH;


-- =====================================================================
-- 2. MODE A — BASELINE against built-in sample data (quickest sanity check)
-- =====================================================================
-- Example: TPC-H Q1 against SF10 sample. Swap TPCH_SF10 for SF1 / SF100.
-- Note the date rewrite: DATE '1998-12-01' - INTERVAL '90' DAY  ->  DATEADD(day, -90, ...).
SELECT l_returnflag, l_linestatus,
       sum(l_quantity) AS sum_qty,
       sum(l_extendedprice) AS sum_base_price,
       sum(l_extendedprice*(1-l_discount)) AS sum_disc_price,
       sum(l_extendedprice*(1-l_discount)*(1+l_tax)) AS sum_charge,
       avg(l_quantity), avg(l_extendedprice), avg(l_discount), count(*)
FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF10.LINEITEM
WHERE l_shipdate <= dateadd(day, -90, to_date('1998-12-01'))
GROUP BY 1,2 ORDER BY 1,2;


-- =====================================================================
-- 3. MODE B — PARITY: external stage on the SAME ADLS Parquet
-- =====================================================================
-- One-time: a STORAGE INTEGRATION authorises Snowflake to the ADLS account.
-- Run CREATE STORAGE INTEGRATION as ACCOUNTADMIN, then grant Azure consent in the portal.
-- Secrets (tenant id, account name) are referenced here, but the actual OAuth trust is
-- established by Azure admin consent — there are NO keys/SAS tokens inline. Good.
/*
CREATE STORAGE INTEGRATION azure_adls_int
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'AZURE'
  ENABLED = TRUE
  AZURE_TENANT_ID = '<tenant-guid>'
  STORAGE_ALLOWED_LOCATIONS = ('azure://<account>.blob.core.windows.net/data/tpch/');
-- DESC STORAGE INTEGRATION azure_adls_int;  -> consent URL + app to grant Storage Blob Data Reader
*/

-- A named file format keeps the COPY/INFER calls tidy.
CREATE FILE FORMAT IF NOT EXISTS tpch_parquet TYPE = PARQUET;

CREATE STAGE IF NOT EXISTS tpch_adls
  STORAGE_INTEGRATION = azure_adls_int
  URL = 'azure://<account>.blob.core.windows.net/data/tpch/'
  FILE_FORMAT = (TYPE = PARQUET);

-- ---------------------------------------------------------------------
-- Load each table from Parquet. The pattern is identical for all 8 tables:
--   (a) INFER_SCHEMA  -> CREATE TABLE USING TEMPLATE   (derive columns from Parquet)
--   (b) COPY INTO ... MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE  (load by column name)
-- Adjust the 'sf10' path segment to match the scale factor you generated.
-- lineitem is shown first in full; the other 7 use the exact same template.
-- ---------------------------------------------------------------------

-- ===== lineitem (largest table — shown fully) =====
CREATE OR REPLACE TABLE lineitem
  USING TEMPLATE (
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
    FROM TABLE(INFER_SCHEMA(LOCATION=>'@tpch_adls/sf10/lineitem/', FILE_FORMAT=>'tpch_parquet'))
  );
COPY INTO lineitem FROM '@tpch_adls/sf10/lineitem/'
  FILE_FORMAT = (TYPE = PARQUET) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

-- ===== region ===== (repeat pattern)
CREATE OR REPLACE TABLE region
  USING TEMPLATE (
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
    FROM TABLE(INFER_SCHEMA(LOCATION=>'@tpch_adls/sf10/region/', FILE_FORMAT=>'tpch_parquet'))
  );
COPY INTO region FROM '@tpch_adls/sf10/region/'
  FILE_FORMAT = (TYPE = PARQUET) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

-- ===== nation ===== (repeat pattern)
CREATE OR REPLACE TABLE nation
  USING TEMPLATE (
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
    FROM TABLE(INFER_SCHEMA(LOCATION=>'@tpch_adls/sf10/nation/', FILE_FORMAT=>'tpch_parquet'))
  );
COPY INTO nation FROM '@tpch_adls/sf10/nation/'
  FILE_FORMAT = (TYPE = PARQUET) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

-- ===== supplier ===== (repeat pattern)
CREATE OR REPLACE TABLE supplier
  USING TEMPLATE (
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
    FROM TABLE(INFER_SCHEMA(LOCATION=>'@tpch_adls/sf10/supplier/', FILE_FORMAT=>'tpch_parquet'))
  );
COPY INTO supplier FROM '@tpch_adls/sf10/supplier/'
  FILE_FORMAT = (TYPE = PARQUET) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

-- ===== customer ===== (repeat pattern)
CREATE OR REPLACE TABLE customer
  USING TEMPLATE (
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
    FROM TABLE(INFER_SCHEMA(LOCATION=>'@tpch_adls/sf10/customer/', FILE_FORMAT=>'tpch_parquet'))
  );
COPY INTO customer FROM '@tpch_adls/sf10/customer/'
  FILE_FORMAT = (TYPE = PARQUET) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

-- ===== part ===== (repeat pattern)
CREATE OR REPLACE TABLE part
  USING TEMPLATE (
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
    FROM TABLE(INFER_SCHEMA(LOCATION=>'@tpch_adls/sf10/part/', FILE_FORMAT=>'tpch_parquet'))
  );
COPY INTO part FROM '@tpch_adls/sf10/part/'
  FILE_FORMAT = (TYPE = PARQUET) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

-- ===== partsupp ===== (repeat pattern)
CREATE OR REPLACE TABLE partsupp
  USING TEMPLATE (
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
    FROM TABLE(INFER_SCHEMA(LOCATION=>'@tpch_adls/sf10/partsupp/', FILE_FORMAT=>'tpch_parquet'))
  );
COPY INTO partsupp FROM '@tpch_adls/sf10/partsupp/'
  FILE_FORMAT = (TYPE = PARQUET) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

-- ===== orders ===== (repeat pattern)
CREATE OR REPLACE TABLE orders
  USING TEMPLATE (
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
    FROM TABLE(INFER_SCHEMA(LOCATION=>'@tpch_adls/sf10/orders/', FILE_FORMAT=>'tpch_parquet'))
  );
COPY INTO orders FROM '@tpch_adls/sf10/orders/'
  FILE_FORMAT = (TYPE = PARQUET) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

-- Sanity check row counts after loading (SF10 ballpark: lineitem ~60M, orders ~15M).
-- SELECT 'lineitem' t, COUNT(*) c FROM lineitem
-- UNION ALL SELECT 'orders', COUNT(*) FROM orders
-- UNION ALL SELECT 'partsupp', COUNT(*) FROM partsupp
-- UNION ALL SELECT 'part', COUNT(*) FROM part
-- UNION ALL SELECT 'customer', COUNT(*) FROM customer
-- UNION ALL SELECT 'supplier', COUNT(*) FROM supplier
-- UNION ALL SELECT 'nation', COUNT(*) FROM nation
-- UNION ALL SELECT 'region', COUNT(*) FROM region;


-- =====================================================================
-- 4. Shared results table
-- =====================================================================
-- Every engine (polars, duckdb, databricks, snowflake, ...) appends rows with
-- EXACTLY these columns. Offline comparison/reporting reads from here.
CREATE TABLE IF NOT EXISTS BENCH.TPCH.RUNS (
    engine        STRING,        -- e.g. 'snowflake'
    sf            INTEGER,       -- scale factor, e.g. 10
    query         STRING,        -- 'q01' .. 'q22'
    run_idx       INTEGER,       -- 0-based repetition index
    wall_ms       FLOAT,         -- client-side wall-clock milliseconds
    rows          INTEGER,       -- number of result rows returned
    correct       BOOLEAN,       -- nullable; NULL for Snowflake (checked offline vs DuckDB)
    config        STRING,        -- free-form, e.g. 'MEDIUM'
    est_cost_usd  FLOAT,         -- nullable; estimated $ cost of the run
    ts            FLOAT          -- epoch seconds when the run finished
);


-- =====================================================================
-- 5. ==== Python cell (Snowflake Notebook / Snowpark) ====
-- =====================================================================
-- Everything between the triple-backtick fences below is a PYTHON cell.
-- In a Snowflake Notebook: create a new cell, set its type to "Python", and
-- paste the contents. `session` is the pre-wired Snowpark session in notebooks;
-- if running standalone, build it from Session.builder.configs(...).create().
--
-- This cell defines all 22 Snowflake-dialect queries, runs each RUNS_PER_QUERY
-- times, times wall-clock with time.perf_counter(), and appends one RUNS row
-- per execution. correct is left as None (Snowflake parity correctness is checked
-- offline against the DuckDB reference outputs).
--
-- ```python
-- import time
-- from snowflake.snowpark.context import get_active_session
-- from snowflake.snowpark import Session   # only needed if building a session yourself
--
-- session = get_active_session()           # Snowflake Notebook provides this
--
-- # ---- Benchmark knobs --------------------------------------------------
-- SF             = 10          # scale factor of the data you loaded above
-- RUNS_PER_QUERY = 3           # repetitions per query (take min/median offline)
-- WAREHOUSE_SIZE = "MEDIUM"    # must match BENCH_WH; drives the cost estimate
--
-- # ---- Cost model (DOCUMENTED ASSUMPTION) -------------------------------
-- # Snowflake bills by warehouse credits/hour. Standard-edition credit sizes:
-- #   XSMALL=1, SMALL=2, MEDIUM=4, LARGE=8, XLARGE=16, ... (doubles each step).
-- # We assume $3.00 per credit (Standard edition, on-demand; adjust for your contract).
-- # est_cost_usd = credits_per_hour * $/credit * (wall_seconds / 3600)
-- # This is a *client-side wall-clock* estimate, not a billed-seconds figure;
-- # for the authoritative number reconcile against ACCOUNT_USAGE later.
-- CREDITS_PER_HOUR = {
--     "XSMALL": 1, "SMALL": 2, "MEDIUM": 4, "LARGE": 8,
--     "XLARGE": 16, "2XLARGE": 32, "3XLARGE": 64, "4XLARGE": 128,
-- }
-- USD_PER_CREDIT = 3.00
--
-- def est_cost_usd(wall_seconds: float, size: str) -> float:
--     cph = CREDITS_PER_HOUR.get(size.upper(), 4)   # default MEDIUM=4
--     return cph * USD_PER_CREDIT * (wall_seconds / 3600.0)
--
-- # ---- The 22 TPC-H queries, Snowflake dialect --------------------------
-- # Faithful to benchmark/queries/tpch_q*.sql: same constants, ORDER BY, LIMIT.
-- # DuckDB `DATE '...' +/- INTERVAL 'n' UNIT` rewritten as DATEADD(unit, n, ...).
-- QUERIES = {
--     "q01": """
-- SELECT
--     l_returnflag,
--     l_linestatus,
--     SUM(l_quantity) AS sum_qty,
--     SUM(l_extendedprice) AS sum_base_price,
--     SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
--     SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
--     AVG(l_quantity) AS avg_qty,
--     AVG(l_extendedprice) AS avg_price,
--     AVG(l_discount) AS avg_disc,
--     COUNT(*) AS count_order
-- FROM lineitem
-- WHERE l_shipdate <= DATEADD(day, -90, DATE '1998-12-01')
-- GROUP BY l_returnflag, l_linestatus
-- ORDER BY l_returnflag, l_linestatus
-- """,
--     "q02": """
-- SELECT
--     s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, s_comment
-- FROM part, supplier, partsupp, nation, region
-- WHERE p_partkey = ps_partkey
--     AND s_suppkey = ps_suppkey
--     AND p_size = 15
--     AND p_type LIKE '%BRASS'
--     AND s_nationkey = n_nationkey
--     AND n_regionkey = r_regionkey
--     AND r_name = 'EUROPE'
--     AND ps_supplycost = (
--         SELECT MIN(ps_supplycost)
--         FROM partsupp, supplier, nation, region
--         WHERE p_partkey = ps_partkey
--             AND s_suppkey = ps_suppkey
--             AND s_nationkey = n_nationkey
--             AND n_regionkey = r_regionkey
--             AND r_name = 'EUROPE'
--     )
-- ORDER BY s_acctbal DESC, n_name, s_name, p_partkey
-- LIMIT 100
-- """,
--     "q03": """
-- SELECT
--     l_orderkey,
--     SUM(l_extendedprice * (1 - l_discount)) AS revenue,
--     o_orderdate,
--     o_shippriority
-- FROM customer, orders, lineitem
-- WHERE c_mktsegment = 'BUILDING'
--     AND c_custkey = o_custkey
--     AND l_orderkey = o_orderkey
--     AND o_orderdate < DATE '1995-03-15'
--     AND l_shipdate > DATE '1995-03-15'
-- GROUP BY l_orderkey, o_orderdate, o_shippriority
-- ORDER BY revenue DESC, o_orderdate
-- LIMIT 10
-- """,
--     "q04": """
-- SELECT
--     o_orderpriority,
--     COUNT(*) AS order_count
-- FROM orders
-- WHERE o_orderdate >= DATE '1993-07-01'
--     AND o_orderdate < DATEADD(month, 3, DATE '1993-07-01')
--     AND EXISTS (
--         SELECT * FROM lineitem
--         WHERE l_orderkey = o_orderkey
--             AND l_commitdate < l_receiptdate
--     )
-- GROUP BY o_orderpriority
-- ORDER BY o_orderpriority
-- """,
--     "q05": """
-- SELECT
--     n_name,
--     SUM(l_extendedprice * (1 - l_discount)) AS revenue
-- FROM customer, orders, lineitem, supplier, nation, region
-- WHERE c_custkey = o_custkey
--     AND l_orderkey = o_orderkey
--     AND l_suppkey = s_suppkey
--     AND c_nationkey = s_nationkey
--     AND s_nationkey = n_nationkey
--     AND n_regionkey = r_regionkey
--     AND r_name = 'ASIA'
--     AND o_orderdate >= DATE '1994-01-01'
--     AND o_orderdate < DATEADD(year, 1, DATE '1994-01-01')
-- GROUP BY n_name
-- ORDER BY revenue DESC
-- """,
--     "q06": """
-- SELECT
--     SUM(l_extendedprice * l_discount) AS revenue
-- FROM lineitem
-- WHERE l_shipdate >= DATE '1994-01-01'
--     AND l_shipdate < DATEADD(year, 1, DATE '1994-01-01')
--     AND l_discount BETWEEN 0.06 - 0.01 AND 0.06 + 0.01
--     AND l_quantity < 24
-- """,
--     "q07": """
-- SELECT
--     supp_nation,
--     cust_nation,
--     l_year,
--     SUM(volume) AS revenue
-- FROM (
--     SELECT
--         n1.n_name AS supp_nation,
--         n2.n_name AS cust_nation,
--         YEAR(l_shipdate) AS l_year,
--         l_extendedprice * (1 - l_discount) AS volume
--     FROM supplier, lineitem, orders, customer, nation n1, nation n2
--     WHERE s_suppkey = l_suppkey
--         AND o_orderkey = l_orderkey
--         AND c_custkey = o_custkey
--         AND s_nationkey = n1.n_nationkey
--         AND c_nationkey = n2.n_nationkey
--         AND (
--             (n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY')
--             OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE')
--         )
--         AND l_shipdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
-- ) AS shipping
-- GROUP BY supp_nation, cust_nation, l_year
-- ORDER BY supp_nation, cust_nation, l_year
-- """,
--     "q08": """
-- SELECT
--     o_year,
--     SUM(CASE WHEN nation = 'BRAZIL' THEN volume ELSE 0 END) / SUM(volume) AS mkt_share
-- FROM (
--     SELECT
--         YEAR(o_orderdate) AS o_year,
--         l_extendedprice * (1 - l_discount) AS volume,
--         n2.n_name AS nation
--     FROM part, supplier, lineitem, orders, customer, nation n1, nation n2, region
--     WHERE p_partkey = l_partkey
--         AND s_suppkey = l_suppkey
--         AND l_orderkey = o_orderkey
--         AND o_custkey = c_custkey
--         AND c_nationkey = n1.n_nationkey
--         AND n1.n_regionkey = r_regionkey
--         AND r_name = 'AMERICA'
--         AND s_nationkey = n2.n_nationkey
--         AND o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
--         AND p_type = 'ECONOMY ANODIZED STEEL'
-- ) AS all_nations
-- GROUP BY o_year
-- ORDER BY o_year
-- """,
--     "q09": """
-- SELECT
--     nation,
--     o_year,
--     SUM(amount) AS sum_profit
-- FROM (
--     SELECT
--         n_name AS nation,
--         YEAR(o_orderdate) AS o_year,
--         l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount
--     FROM part, supplier, lineitem, partsupp, orders, nation
--     WHERE s_suppkey = l_suppkey
--         AND ps_suppkey = l_suppkey
--         AND ps_partkey = l_partkey
--         AND p_partkey = l_partkey
--         AND o_orderkey = l_orderkey
--         AND s_nationkey = n_nationkey
--         AND p_name LIKE '%green%'
-- ) AS profit
-- GROUP BY nation, o_year
-- ORDER BY nation, o_year DESC
-- """,
--     "q10": """
-- SELECT
--     c_custkey,
--     c_name,
--     SUM(l_extendedprice * (1 - l_discount)) AS revenue,
--     c_acctbal,
--     n_name,
--     c_address,
--     c_phone,
--     c_comment
-- FROM customer, orders, lineitem, nation
-- WHERE c_custkey = o_custkey
--     AND l_orderkey = o_orderkey
--     AND o_orderdate >= DATE '1993-10-01'
--     AND o_orderdate < DATEADD(month, 3, DATE '1993-10-01')
--     AND l_returnflag = 'R'
--     AND c_nationkey = n_nationkey
-- GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
-- ORDER BY revenue DESC
-- LIMIT 20
-- """,
--     "q11": """
-- SELECT
--     ps_partkey,
--     SUM(ps_supplycost * ps_availqty) AS value
-- FROM partsupp, supplier, nation
-- WHERE ps_suppkey = s_suppkey
--     AND s_nationkey = n_nationkey
--     AND n_name = 'GERMANY'
-- GROUP BY ps_partkey
-- HAVING SUM(ps_supplycost * ps_availqty) > (
--     SELECT SUM(ps_supplycost * ps_availqty) * 0.0001000000
--     FROM partsupp, supplier, nation
--     WHERE ps_suppkey = s_suppkey
--         AND s_nationkey = n_nationkey
--         AND n_name = 'GERMANY'
-- )
-- ORDER BY value DESC
-- """,
--     "q12": """
-- SELECT
--     l_shipmode,
--     SUM(CASE
--         WHEN o_orderpriority = '1-URGENT' OR o_orderpriority = '2-HIGH' THEN 1
--         ELSE 0
--     END) AS high_line_count,
--     SUM(CASE
--         WHEN o_orderpriority <> '1-URGENT' AND o_orderpriority <> '2-HIGH' THEN 1
--         ELSE 0
--     END) AS low_line_count
-- FROM orders, lineitem
-- WHERE o_orderkey = l_orderkey
--     AND l_shipmode IN ('MAIL', 'SHIP')
--     AND l_commitdate < l_receiptdate
--     AND l_shipdate < l_commitdate
--     AND l_receiptdate >= DATE '1994-01-01'
--     AND l_receiptdate < DATEADD(year, 1, DATE '1994-01-01')
-- GROUP BY l_shipmode
-- ORDER BY l_shipmode
-- """,
--     "q13": """
-- SELECT
--     c_count,
--     COUNT(*) AS custdist
-- FROM (
--     SELECT
--         c_custkey,
--         COUNT(o_orderkey) AS c_count
--     FROM customer LEFT OUTER JOIN orders
--         ON c_custkey = o_custkey
--         AND o_comment NOT LIKE '%special%requests%'
--     GROUP BY c_custkey
-- ) AS c_orders
-- GROUP BY c_count
-- ORDER BY custdist DESC, c_count DESC
-- """,
--     "q14": """
-- SELECT
--     100.00 * SUM(CASE
--         WHEN p_type LIKE 'PROMO%' THEN l_extendedprice * (1 - l_discount)
--         ELSE 0
--     END) / SUM(l_extendedprice * (1 - l_discount)) AS promo_revenue
-- FROM lineitem, part
-- WHERE l_partkey = p_partkey
--     AND l_shipdate >= DATE '1995-09-01'
--     AND l_shipdate < DATEADD(month, 1, DATE '1995-09-01')
-- """,
--     "q15": """
-- WITH revenue AS (
--     SELECT
--         l_suppkey AS supplier_no,
--         SUM(l_extendedprice * (1 - l_discount)) AS total_revenue
--     FROM lineitem
--     WHERE l_shipdate >= DATE '1996-01-01'
--         AND l_shipdate < DATEADD(month, 3, DATE '1996-01-01')
--     GROUP BY l_suppkey
-- )
-- SELECT
--     s_suppkey,
--     s_name,
--     s_address,
--     s_phone,
--     total_revenue
-- FROM supplier, revenue
-- WHERE s_suppkey = supplier_no
--     AND total_revenue = (SELECT MAX(total_revenue) FROM revenue)
-- ORDER BY s_suppkey
-- """,
--     "q16": """
-- SELECT
--     p_brand,
--     p_type,
--     p_size,
--     COUNT(DISTINCT ps_suppkey) AS supplier_cnt
-- FROM partsupp, part
-- WHERE p_partkey = ps_partkey
--     AND p_brand <> 'Brand#45'
--     AND p_type NOT LIKE 'MEDIUM POLISHED%'
--     AND p_size IN (49, 14, 23, 45, 19, 3, 36, 9)
--     AND ps_suppkey NOT IN (
--         SELECT s_suppkey
--         FROM supplier
--         WHERE s_comment LIKE '%Customer%Complaints%'
--     )
-- GROUP BY p_brand, p_type, p_size
-- ORDER BY supplier_cnt DESC, p_brand, p_type, p_size
-- """,
--     "q17": """
-- SELECT
--     SUM(l_extendedprice) / 7.0 AS avg_yearly
-- FROM lineitem, part
-- WHERE p_partkey = l_partkey
--     AND p_brand = 'Brand#23'
--     AND p_container = 'MED BOX'
--     AND l_quantity < (
--         SELECT 0.2 * AVG(l_quantity)
--         FROM lineitem
--         WHERE l_partkey = p_partkey
--     )
-- """,
--     "q18": """
-- SELECT
--     c_name,
--     c_custkey,
--     o_orderkey,
--     o_orderdate,
--     o_totalprice,
--     SUM(l_quantity)
-- FROM customer, orders, lineitem
-- WHERE o_orderkey IN (
--         SELECT l_orderkey
--         FROM lineitem
--         GROUP BY l_orderkey
--         HAVING SUM(l_quantity) > 300
--     )
--     AND c_custkey = o_custkey
--     AND o_orderkey = l_orderkey
-- GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
-- ORDER BY o_totalprice DESC, o_orderdate
-- LIMIT 100
-- """,
--     "q19": """
-- SELECT
--     SUM(l_extendedprice * (1 - l_discount)) AS revenue
-- FROM lineitem, part
-- WHERE (
--         p_partkey = l_partkey
--         AND p_brand = 'Brand#12'
--         AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
--         AND l_quantity >= 1 AND l_quantity <= 1 + 10
--         AND p_size BETWEEN 1 AND 5
--         AND l_shipmode IN ('AIR', 'AIR REG')
--         AND l_shipinstruct = 'DELIVER IN PERSON'
--     )
--     OR (
--         p_partkey = l_partkey
--         AND p_brand = 'Brand#23'
--         AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
--         AND l_quantity >= 10 AND l_quantity <= 10 + 10
--         AND p_size BETWEEN 1 AND 10
--         AND l_shipmode IN ('AIR', 'AIR REG')
--         AND l_shipinstruct = 'DELIVER IN PERSON'
--     )
--     OR (
--         p_partkey = l_partkey
--         AND p_brand = 'Brand#34'
--         AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
--         AND l_quantity >= 20 AND l_quantity <= 20 + 10
--         AND p_size BETWEEN 1 AND 15
--         AND l_shipmode IN ('AIR', 'AIR REG')
--         AND l_shipinstruct = 'DELIVER IN PERSON'
--     )
-- """,
--     "q20": """
-- SELECT
--     s_name,
--     s_address
-- FROM supplier, nation
-- WHERE s_suppkey IN (
--         SELECT ps_suppkey
--         FROM partsupp
--         WHERE ps_partkey IN (
--                 SELECT p_partkey
--                 FROM part
--                 WHERE p_name LIKE 'forest%'
--             )
--             AND ps_availqty > (
--                 SELECT 0.5 * SUM(l_quantity)
--                 FROM lineitem
--                 WHERE l_partkey = ps_partkey
--                     AND l_suppkey = ps_suppkey
--                     AND l_shipdate >= DATE '1994-01-01'
--                     AND l_shipdate < DATEADD(year, 1, DATE '1994-01-01')
--             )
--     )
--     AND s_nationkey = n_nationkey
--     AND n_name = 'CANADA'
-- ORDER BY s_name
-- """,
--     "q21": """
-- SELECT
--     s_name,
--     COUNT(*) AS numwait
-- FROM supplier, lineitem l1, orders, nation
-- WHERE s_suppkey = l1.l_suppkey
--     AND o_orderkey = l1.l_orderkey
--     AND o_orderstatus = 'F'
--     AND l1.l_receiptdate > l1.l_commitdate
--     AND EXISTS (
--         SELECT *
--         FROM lineitem l2
--         WHERE l2.l_orderkey = l1.l_orderkey
--             AND l2.l_suppkey <> l1.l_suppkey
--     )
--     AND NOT EXISTS (
--         SELECT *
--         FROM lineitem l3
--         WHERE l3.l_orderkey = l1.l_orderkey
--             AND l3.l_suppkey <> l1.l_suppkey
--             AND l3.l_receiptdate > l3.l_commitdate
--     )
--     AND s_nationkey = n_nationkey
--     AND n_name = 'SAUDI ARABIA'
-- GROUP BY s_name
-- ORDER BY numwait DESC, s_name
-- LIMIT 100
-- """,
--     "q22": """
-- SELECT
--     cntrycode,
--     COUNT(*) AS numcust,
--     SUM(c_acctbal) AS totacctbal
-- FROM (
--     SELECT
--         SUBSTRING(c_phone, 1, 2) AS cntrycode,
--         c_acctbal
--     FROM customer
--     WHERE SUBSTRING(c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')
--         AND c_acctbal > (
--             SELECT AVG(c_acctbal)
--             FROM customer
--             WHERE c_acctbal > 0.00
--                 AND SUBSTRING(c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')
--         )
--         AND NOT EXISTS (
--             SELECT *
--             FROM orders
--             WHERE o_custkey = c_custkey
--         )
-- ) AS custsale
-- GROUP BY cntrycode
-- ORDER BY cntrycode
-- """,
-- }
-- assert len(QUERIES) == 22, f"expected 22 queries, got {len(QUERIES)}"
--
-- # ---- Run loop: time each query, append rows to BENCH.TPCH.RUNS ---------
-- RUNS_SCHEMA = [
--     "engine", "sf", "query", "run_idx", "wall_ms",
--     "rows", "correct", "config", "est_cost_usd", "ts",
-- ]
--
-- rows_to_write = []
-- for qname, sql in QUERIES.items():
--     for run_idx in range(RUNS_PER_QUERY):
--         t0 = time.perf_counter()
--         result = session.sql(sql).collect()   # .collect() forces materialization
--         wall_s = time.perf_counter() - t0
--         wall_ms = wall_s * 1000.0
--         n_rows = len(result)
--         rows_to_write.append((
--             "snowflake",                 # engine
--             SF,                          # sf
--             qname,                       # query
--             run_idx,                     # run_idx
--             wall_ms,                     # wall_ms
--             n_rows,                      # rows
--             None,                        # correct (checked offline vs DuckDB)
--             WAREHOUSE_SIZE,              # config
--             est_cost_usd(wall_s, WAREHOUSE_SIZE),  # est_cost_usd
--             time.time(),                 # ts (epoch seconds)
--         ))
--         print(f"{qname} run {run_idx}: {wall_ms:8.1f} ms, {n_rows} rows")
--
-- # Append all rows in one shot. Column order must match RUNS_SCHEMA / table DDL.
-- df = session.create_dataframe(rows_to_write, schema=RUNS_SCHEMA)
-- df.write.mode("append").save_as_table("BENCH.TPCH.RUNS")
-- print(f"Wrote {len(rows_to_write)} rows to BENCH.TPCH.RUNS")
--
-- # ---- Cross-check: server-side elapsed from QUERY_HISTORY --------------
-- # Snowflake records authoritative server execution time. The Snowpark client
-- # also exposes the last query id via session.query_history(); here we just read
-- # recent history for the warehouse and compare against our wall-clock numbers.
-- # ACCOUNT_USAGE.QUERY_HISTORY has up to ~45 min latency; INFORMATION_SCHEMA is live.
-- hist = session.sql("""
--     SELECT query_id,
--            LEFT(query_text, 60) AS query_text,
--            total_elapsed_time / 1000.0 AS server_elapsed_s,
--            warehouse_size,
--            start_time
--     FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY())
--     WHERE warehouse_name = 'BENCH_WH'
--     ORDER BY start_time DESC
--     LIMIT 50
-- """).collect()
-- for r in hist:
--     print(r)
--
-- # Tip: to read a specific result set's stats you can also use RESULT_SCAN:
-- #   SELECT * FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
-- # and pull execution metadata from the query profile via the Snowsight UI.
-- ```


-- =====================================================================
-- 6. Stop paying for idle compute  (RUN THIS WHEN DONE!)
-- =====================================================================
-- !!! IMPORTANT !!! A running warehouse bills continuously until it suspends.
-- AUTO_SUSPEND=60 will eventually stop it, but suspend explicitly to be safe.
ALTER WAREHOUSE BENCH_WH SUSPEND;   -- avoid paying for idle compute when done
