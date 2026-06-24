-- =====================================================================
-- TPC-H benchmark — Snowflake
-- Runnable as a Snowsight worksheet, or paste cells into a Snowflake Notebook.
-- Two modes:
--   (A) BASELINE  -> built-in SNOWFLAKE_SAMPLE_DATA.TPCH_SF<N>  (zero setup)
--   (B) PARITY    -> load the SAME ADLS Parquet the other engines read, via external stage
-- Default headline numbers come from PARITY. Secrets via a STORAGE INTEGRATION, never inline.
-- =====================================================================

-- ---- Compute + namespaces -------------------------------------------------
CREATE WAREHOUSE IF NOT EXISTS BENCH_WH
  WAREHOUSE_SIZE = 'MEDIUM'        -- vary this to study the cost/latency trade-off
  AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE;
USE WAREHOUSE BENCH_WH;

CREATE DATABASE IF NOT EXISTS BENCH;
CREATE SCHEMA   IF NOT EXISTS BENCH.TPCH;
USE SCHEMA BENCH.TPCH;

-- =====================================================================
-- MODE A — BASELINE against built-in sample data (quickest sanity check)
-- =====================================================================
-- Example: TPC-H Q1 against SF10 sample. Swap TPCH_SF10 for SF1 / SF100.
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
-- MODE B — PARITY: external stage on the SAME ADLS Parquet
-- =====================================================================
-- One-time: a STORAGE INTEGRATION authorises Snowflake to the ADLS account.
-- Run CREATE STORAGE INTEGRATION as ACCOUNTADMIN, then grant Azure consent in the portal.
/*
CREATE STORAGE INTEGRATION azure_adls_int
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'AZURE'
  ENABLED = TRUE
  AZURE_TENANT_ID = '<tenant-guid>'
  STORAGE_ALLOWED_LOCATIONS = ('azure://<account>.blob.core.windows.net/data/tpch/');
-- DESC STORAGE INTEGRATION azure_adls_int;  -> consent URL + app to grant Storage Blob Data Reader
*/

CREATE STAGE IF NOT EXISTS tpch_adls
  STORAGE_INTEGRATION = azure_adls_int
  URL = 'azure://<account>.blob.core.windows.net/data/tpch/'
  FILE_FORMAT = (TYPE = PARQUET);

-- Load each table from Parquet (schema inferred). Repeat per table; lineitem shown.
CREATE OR REPLACE TABLE lineitem
  USING TEMPLATE (
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
    FROM TABLE(INFER_SCHEMA(LOCATION=>'@tpch_adls/sf10/lineitem/', FILE_FORMAT=>'parquet'))
  );
COPY INTO lineitem FROM '@tpch_adls/sf10/lineitem/'
  FILE_FORMAT = (TYPE = PARQUET) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
-- ... repeat for region, nation, supplier, customer, part, partsupp, orders

-- =====================================================================
-- Timings: run the 22 queries, then read elapsed from QUERY_HISTORY.
-- Claude Code: parameterise this (Snowflake Notebook + Snowpark loop) to append into the
-- shared results schema, or export QUERY_HISTORY to the results stage.
-- =====================================================================
ALTER WAREHOUSE BENCH_WH SUSPEND;   -- avoid paying for idle compute when done
SELECT query_id, query_text, total_elapsed_time/1000 AS elapsed_s, warehouse_size
FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY())
WHERE query_text ILIKE '%lineitem%'
ORDER BY start_time DESC;
