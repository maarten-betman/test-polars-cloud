"""reference.py — DuckDB as the correctness oracle.

The methodology says: a fast wrong answer is worthless. So every engine's result for a
query is checked against DuckDB's result for the *same* query over the *same* Parquet.
This module computes those reference results once (over local Parquet) and caches them,
so the Polars / Polars-Cloud runners can verify correctness without re-deriving them.
"""
from __future__ import annotations

import duckdb
import polars as pl

from config import local_table_glob, query_ids, read_sql
from harness import to_comparable
from polars_queries import TABLES


def _connect(sf: int) -> duckdb.DuckDBPyConnection:
    """A DuckDB connection with the 8 TPC-H tables registered as views over local Parquet."""
    con = duckdb.connect()
    for t in TABLES:
        con.execute(
            f"CREATE OR REPLACE VIEW {t} AS "
            f"SELECT * FROM read_parquet('{local_table_glob(sf, t)}')"
        )
    return con


def duckdb_reference(sf: int, qids: list[str] | None = None) -> dict[str, pl.DataFrame]:
    """Return {qid: sorted Polars DataFrame} of DuckDB's answer for each query.

    Used as the ground truth in correctness checks. Sorted via to_comparable so the
    comparison is order-insensitive (engines may emit equal rows in different orders
    beyond what the query's ORDER BY pins down).
    """
    qids = qids or query_ids()
    con = _connect(sf)
    ref: dict[str, pl.DataFrame] = {}
    for qid in qids:
        # .pl() fully materialises (see run_duckdb for why we avoid the streaming .arrow()).
        ref[qid] = to_comparable(con.execute(read_sql(qid)).pl())
    con.close()
    return ref
