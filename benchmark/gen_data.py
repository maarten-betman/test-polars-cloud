"""gen_data.py — generate TPC-H once with DuckDB, export to Parquet, upload to ADLS Gen2.

This is the single source of truth for the benchmark data: every engine reads these bytes.
Run locally; needs `pip install duckdb azure-storage-file-datalake azure-identity`.

Usage:
    python gen_data.py --sf 10 --out ./data --account polarsbenchdata --container data --upload
"""
from __future__ import annotations
import argparse, pathlib, duckdb

TABLES = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]


def generate(sf: int, out: pathlib.Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("INSTALL tpch; LOAD tpch;")
    con.execute(f"CALL dbgen(sf={sf});")
    for t in TABLES:
        dest = out / f"sf{sf}" / t
        dest.mkdir(parents=True, exist_ok=True)
        # One Parquet file per table keeps things simple; partition lineitem if you go big.
        con.execute(f"COPY {t} TO '{dest}/{t}.parquet' (FORMAT PARQUET);")
        print("wrote", dest)
    con.close()


def upload(sf: int, out: pathlib.Path, account: str, container: str) -> None:
    from azure.identity import DefaultAzureCredential
    from azure.storage.filedatalake import DataLakeServiceClient

    svc = DataLakeServiceClient(
        account_url=f"https://{account}.dfs.core.windows.net",
        credential=DefaultAzureCredential(),
    )
    fs = svc.get_file_system_client(container)
    base = out / f"sf{sf}"
    for f in base.rglob("*.parquet"):
        rel = f.relative_to(out).as_posix()  # sf10/lineitem/lineitem.parquet
        remote = f"tpch/{rel}"
        print("upload ->", remote)
        fc = fs.get_file_client(remote)
        with open(f, "rb") as data:
            fc.upload_data(data, overwrite=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--sf", type=int, default=10)
    p.add_argument("--out", type=pathlib.Path, default=pathlib.Path("./data"))
    p.add_argument("--account", default="")
    p.add_argument("--container", default="data")
    p.add_argument("--upload", action="store_true")
    a = p.parse_args()

    generate(a.sf, a.out)
    if a.upload:
        assert a.account, "--account required for upload"
        upload(a.sf, a.out, a.account, a.container)
