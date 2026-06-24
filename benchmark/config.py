"""config.py — shared configuration & path helpers for the local Python runners.

Keeps environment handling in one place so the three runners (DuckDB, Polars local,
Polars Cloud) agree on *where the data lives* and *how queries are addressed*. Reading
the same Parquet bytes from every engine is what makes the comparison apples-to-apples,
so the path logic lives here rather than being re-derived in each runner.
"""
from __future__ import annotations

import os
import pathlib

HERE = pathlib.Path(__file__).parent
QUERY_DIR = HERE / "queries"
RESULTS_DIR = HERE / "results"


def load_dotenv(path: str | os.PathLike | None = None) -> None:
    """Minimal .env loader (no third-party dependency).

    Loads KEY=VALUE lines from a .env at the repo root into os.environ *without*
    overwriting variables that are already set in the real environment. We keep this
    tiny on purpose; if you prefer, `pip install python-dotenv` and swap it in.
    """
    p = pathlib.Path(path) if path else (HERE.parent / ".env")
    if not p.exists():
        return
    for raw in p.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key, value = key.strip(), value.strip().strip('"').strip("'")
        os.environ.setdefault(key, value)


# ---------------------------------------------------------------------------
# Local Parquet layout (what gen_data.py writes): <root>/sf<SF>/<table>/<table>.parquet
# ---------------------------------------------------------------------------
def local_data_root() -> pathlib.Path:
    """Root directory of generated Parquet (override with $BENCH_DATA_DIR)."""
    return pathlib.Path(os.environ.get("BENCH_DATA_DIR", HERE.parent / "data"))


def local_table_glob(sf: int, table: str, root: pathlib.Path | None = None) -> str:
    """Glob for one table at a scale factor. A glob (not a fixed filename) so it works
    whether the table is a single Parquet file or partitioned into many."""
    root = root or local_data_root()
    return str(root / f"sf{sf}" / table / "*.parquet")


# ---------------------------------------------------------------------------
# ADLS Gen2 layout (what gen_data.py --upload writes, and what the cloud engines read)
#   abfss://<container>@<account>.dfs.core.windows.net/tpch/sf<SF>/<table>/
# ---------------------------------------------------------------------------
def adls_account() -> str:
    return os.environ.get("ADLS_ACCOUNT", "polarsbenchdata")


def adls_container() -> str:
    return os.environ.get("ADLS_CONTAINER", "data")


def adls_table_uri(sf: int, table: str) -> str:
    return (
        f"abfss://{adls_container()}@{adls_account()}.dfs.core.windows.net"
        f"/tpch/sf{sf}/{table}/"
    )


# ---------------------------------------------------------------------------
# SQL query files
# ---------------------------------------------------------------------------
def query_ids() -> list[str]:
    """The 22 query ids in order: ['q01', ..., 'q22']."""
    return [f"q{i:02d}" for i in range(1, 23)]


def read_sql(qid: str) -> str:
    """Return the canonical SQL text for a query id (e.g. 'q01'), without trailing ';'."""
    sql = (QUERY_DIR / f"tpch_{qid}.sql").read_text()
    return sql.strip().rstrip(";")
