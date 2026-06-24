"""Shared TPC-H query definitions as Polars LazyFrame expressions.

This module is the single source of truth for the 22 TPC-H queries, shared by
both the local runner and the cloud runner so the two execute identical logic.

Contract (other code depends on this exactly):
  * ``TABLES`` -- the ordered list of TPC-H table names.
  * ``QUERIES`` -- a dict mapping ``"q01"`` .. ``"q22"`` to functions.
  * Each function has signature ``def qNN(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame``
    where ``t`` maps a table name (e.g. ``"lineitem"``) to an already-scanned
    ``pl.LazyFrame``. The function returns a single ``pl.LazyFrame`` describing
    the query result. It must NOT call ``.collect()`` -- the runner decides where
    and when to materialize the result (locally or in the cloud).

Column names in the scanned frames are the lowercase TPC-H names produced by
DuckDB's ``dbgen`` (``l_orderkey``, ``o_orderdate``, ``c_custkey``, ...). Date
columns are Polars ``Date`` dtype, so we compare them against ``datetime.date``
literals (or precompute interval-shifted dates in Python).

The output column names, ordering, sort keys, and row limits follow the standard
TPC-H result schema and the canonical substitution-parameter values.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Callable

import polars as pl

TABLES: list[str] = [
    "region",
    "nation",
    "supplier",
    "customer",
    "part",
    "partsupp",
    "orders",
    "lineitem",
]


def cast_decimals_to_float(lf: pl.LazyFrame) -> pl.LazyFrame:
    """Cast any Decimal column in a scanned table to Float64.

    TPC-H monetary columns are DECIMAL. SQL engines do the arithmetic at the (growing)
    decimal scale the spec implies, e.g. extendedprice*(1-discount) at scale 4. Polars'
    Decimal arithmetic instead keeps scale 2, which rounds each intermediate product and
    makes large SUMs drift from the SQL reference. The official Polars TPC-H benchmark
    sidesteps this by doing the money math in Float64 — so do we. Apply this once when
    scanning, and every query downstream operates on floats. Documented, not silent.
    """
    decs = [c for c, dt in lf.collect_schema().items() if isinstance(dt, pl.Decimal)]
    return lf.with_columns([pl.col(c).cast(pl.Float64) for c in decs]) if decs else lf


def q01(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Pricing summary report: aggregate lineitems shipped on/before 1998-09-02
    # (1998-12-01 minus 90 days), grouped by return flag and line status.
    var1 = date(1998, 12, 1) - timedelta(days=90)
    return (
        t["lineitem"]
        .filter(pl.col("l_shipdate") <= var1)
        .group_by("l_returnflag", "l_linestatus")
        .agg(
            pl.sum("l_quantity").alias("sum_qty"),
            pl.sum("l_extendedprice").alias("sum_base_price"),
            (pl.col("l_extendedprice") * (1 - pl.col("l_discount")))
            .sum()
            .alias("sum_disc_price"),
            (
                pl.col("l_extendedprice")
                * (1 - pl.col("l_discount"))
                * (1 + pl.col("l_tax"))
            )
            .sum()
            .alias("sum_charge"),
            pl.mean("l_quantity").alias("avg_qty"),
            pl.mean("l_extendedprice").alias("avg_price"),
            pl.mean("l_discount").alias("avg_disc"),
            pl.len().alias("count_order"),
        )
        .sort("l_returnflag", "l_linestatus")
    )


def q02(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Minimum cost supplier: for parts of size 15 of type "%BRASS" in Europe,
    # find the supplier offering the minimum supplycost for each part.
    var1 = 15
    var2 = "BRASS"
    var3 = "EUROPE"

    region_filtered = t["region"].filter(pl.col("r_name") == var3)
    nation_joined = region_filtered.join(
        t["nation"], left_on="r_regionkey", right_on="n_regionkey"
    )
    supplier_joined = nation_joined.join(
        t["supplier"], left_on="n_nationkey", right_on="s_nationkey"
    )
    partsupp_joined = supplier_joined.join(
        t["partsupp"], left_on="s_suppkey", right_on="ps_suppkey"
    )
    part_filtered = t["part"].filter(
        (pl.col("p_size") == var1) & (pl.col("p_type").str.ends_with(var2))
    )
    joined = part_filtered.join(
        partsupp_joined, left_on="p_partkey", right_on="ps_partkey"
    )

    # Minimum supplycost per part across all qualifying suppliers.
    min_cost = joined.group_by("p_partkey").agg(
        pl.min("ps_supplycost").alias("ps_supplycost")
    )
    joined = joined.join(min_cost, on=["p_partkey", "ps_supplycost"])

    return (
        joined.select(
            "s_acctbal",
            "s_name",
            "n_name",
            "p_partkey",
            "p_mfgr",
            "s_address",
            "s_phone",
            "s_comment",
        )
        .sort(
            ["s_acctbal", "n_name", "s_name", "p_partkey"],
            descending=[True, False, False, False],
        )
        .limit(100)
    )


def q03(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Shipping priority: unshipped orders with highest revenue for the
    # "BUILDING" market segment as of 1995-03-15.
    var1 = "BUILDING"
    var2 = date(1995, 3, 15)
    return (
        t["customer"]
        .filter(pl.col("c_mktsegment") == var1)
        .join(t["orders"], left_on="c_custkey", right_on="o_custkey")
        .join(t["lineitem"], left_on="o_orderkey", right_on="l_orderkey")
        .filter(pl.col("o_orderdate") < var2)
        .filter(pl.col("l_shipdate") > var2)
        .with_columns(
            (pl.col("l_extendedprice") * (1 - pl.col("l_discount"))).alias("revenue")
        )
        .group_by("o_orderkey", "o_orderdate", "o_shippriority")
        .agg(pl.sum("revenue"))
        .select(
            pl.col("o_orderkey").alias("l_orderkey"),
            "revenue",
            "o_orderdate",
            "o_shippriority",
        )
        .sort(["revenue", "o_orderdate"], descending=[True, False])
        .limit(10)
    )


def q04(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Order priority checking: count orders in Q3 1993 that have at least one
    # line item received later than its committed date.
    var1 = date(1993, 7, 1)
    var2 = date(1993, 10, 1)  # var1 + 3 months (TPC-H Q4 uses INTERVAL '3' MONTH, not 90 days)
    return (
        t["lineitem"]
        .filter(pl.col("l_commitdate") < pl.col("l_receiptdate"))
        .select("l_orderkey")
        .unique()
        .join(t["orders"], left_on="l_orderkey", right_on="o_orderkey")
        .filter((pl.col("o_orderdate") >= var1) & (pl.col("o_orderdate") < var2))
        .group_by("o_orderpriority")
        .agg(pl.len().alias("order_count"))
        .sort("o_orderpriority")
    )


def q05(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Local supplier volume: revenue from supplier and customer in the same
    # nation within ASIA, for orders placed in 1994.
    var1 = "ASIA"
    var2 = date(1994, 1, 1)
    var3 = var2 + timedelta(days=365)
    return (
        t["region"]
        .filter(pl.col("r_name") == var1)
        .join(t["nation"], left_on="r_regionkey", right_on="n_regionkey")
        .join(t["customer"], left_on="n_nationkey", right_on="c_nationkey")
        .join(t["orders"], left_on="c_custkey", right_on="o_custkey")
        .filter((pl.col("o_orderdate") >= var2) & (pl.col("o_orderdate") < var3))
        .join(t["lineitem"], left_on="o_orderkey", right_on="l_orderkey")
        .join(
            t["supplier"],
            left_on=["l_suppkey", "n_nationkey"],
            right_on=["s_suppkey", "s_nationkey"],
        )
        .with_columns(
            (pl.col("l_extendedprice") * (1 - pl.col("l_discount"))).alias("revenue")
        )
        .group_by("n_name")
        .agg(pl.sum("revenue"))
        .sort("revenue", descending=True)
    )


def q06(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Forecasting revenue change: revenue from 1994 lineitems with a discount
    # within 0.06 +/- 0.01 and quantity under 24.
    var1 = date(1994, 1, 1)
    var2 = var1 + timedelta(days=365)
    var3 = 24
    return (
        t["lineitem"]
        .filter(
            (pl.col("l_shipdate") >= var1)
            & (pl.col("l_shipdate") < var2)
            & (pl.col("l_discount").is_between(0.05, 0.07))
            & (pl.col("l_quantity") < var3)
        )
        .select(
            (pl.col("l_extendedprice") * pl.col("l_discount"))
            .sum()
            .alias("revenue")
        )
    )


def q07(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Volume shipping: revenue of goods shipped between FRANCE and GERMANY
    # (in either direction) during 1995-1996, by year.
    var1 = "FRANCE"
    var2 = "GERMANY"
    var3 = date(1995, 1, 1)
    var4 = date(1996, 12, 31)

    n1 = t["nation"].filter(pl.col("n_name") == var1)
    n2 = t["nation"].filter(pl.col("n_name") == var2)

    # Suppliers in FRANCE shipping to customers in GERMANY.
    q_fr_to_de = (
        t["supplier"]
        .join(n1, left_on="s_nationkey", right_on="n_nationkey")
        .join(t["lineitem"], left_on="s_suppkey", right_on="l_suppkey")
        .rename({"n_name": "supp_nation"})
        .join(t["orders"], left_on="l_orderkey", right_on="o_orderkey")
        .join(t["customer"], left_on="o_custkey", right_on="c_custkey")
        .join(n2, left_on="c_nationkey", right_on="n_nationkey")
        .rename({"n_name": "cust_nation"})
    )
    # Suppliers in GERMANY shipping to customers in FRANCE.
    q_de_to_fr = (
        t["supplier"]
        .join(n2, left_on="s_nationkey", right_on="n_nationkey")
        .join(t["lineitem"], left_on="s_suppkey", right_on="l_suppkey")
        .rename({"n_name": "supp_nation"})
        .join(t["orders"], left_on="l_orderkey", right_on="o_orderkey")
        .join(t["customer"], left_on="o_custkey", right_on="c_custkey")
        .join(n1, left_on="c_nationkey", right_on="n_nationkey")
        .rename({"n_name": "cust_nation"})
    )

    return (
        pl.concat([q_fr_to_de, q_de_to_fr])
        .filter(pl.col("l_shipdate").is_between(var3, var4))
        .with_columns(
            (pl.col("l_extendedprice") * (1 - pl.col("l_discount"))).alias("volume"),
            pl.col("l_shipdate").dt.year().alias("l_year"),
        )
        .group_by("supp_nation", "cust_nation", "l_year")
        .agg(pl.sum("volume").alias("revenue"))
        .sort("supp_nation", "cust_nation", "l_year")
    )


def q08(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # National market share: share of BRAZIL in AMERICA for ECONOMY ANODIZED
    # STEEL parts, by order year (1995-1996).
    var1 = "BRAZIL"
    var2 = "AMERICA"
    var3 = "ECONOMY ANODIZED STEEL"
    var4 = date(1995, 1, 1)
    var5 = date(1996, 12, 31)

    n1 = t["nation"].select("n_nationkey", "n_regionkey")
    n2 = t["nation"].select("n_nationkey", "n_name")

    return (
        t["part"]
        .filter(pl.col("p_type") == var3)
        .join(t["lineitem"], left_on="p_partkey", right_on="l_partkey")
        .join(t["supplier"], left_on="l_suppkey", right_on="s_suppkey")
        .join(t["orders"], left_on="l_orderkey", right_on="o_orderkey")
        .filter(pl.col("o_orderdate").is_between(var4, var5))
        .join(t["customer"], left_on="o_custkey", right_on="c_custkey")
        .join(n1, left_on="c_nationkey", right_on="n_nationkey")
        .join(t["region"], left_on="n_regionkey", right_on="r_regionkey")
        .filter(pl.col("r_name") == var2)
        .join(n2, left_on="s_nationkey", right_on="n_nationkey")
        .with_columns(
            pl.col("o_orderdate").dt.year().alias("o_year"),
            (pl.col("l_extendedprice") * (1 - pl.col("l_discount"))).alias("volume"),
        )
        .with_columns(pl.col("n_name").alias("nation"))
        .group_by("o_year")
        .agg(
            (
                pl.when(pl.col("nation") == var1)
                .then(pl.col("volume"))
                .otherwise(0)
                .sum()
                / pl.col("volume").sum()
            )
            .alias("mkt_share")
        )
        .sort("o_year")
    )


def q09(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Product type profit measure: profit on parts containing "green",
    # by supplier nation and order year.
    var1 = "green"
    return (
        t["part"]
        .filter(pl.col("p_name").str.contains(var1))
        .join(t["partsupp"], left_on="p_partkey", right_on="ps_partkey")
        .join(t["lineitem"], left_on="p_partkey", right_on="l_partkey")
        .filter(pl.col("ps_suppkey") == pl.col("l_suppkey"))
        .join(t["supplier"], left_on="l_suppkey", right_on="s_suppkey")
        .join(t["orders"], left_on="l_orderkey", right_on="o_orderkey")
        .join(t["nation"], left_on="s_nationkey", right_on="n_nationkey")
        .with_columns(
            pl.col("o_orderdate").dt.year().alias("o_year"),
            (
                pl.col("l_extendedprice") * (1 - pl.col("l_discount"))
                - pl.col("ps_supplycost") * pl.col("l_quantity")
            ).alias("amount"),
        )
        .group_by("n_name", "o_year")
        .agg(pl.sum("amount").alias("sum_profit"))
        .select(
            pl.col("n_name").alias("nation"),
            pl.col("o_year"),
            pl.col("sum_profit").round(2),
        )
        .sort(["nation", "o_year"], descending=[False, True])
    )


def q10(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Returned item reporting: top customers by lost revenue from returned
    # items on orders placed in Q4 1993.
    var1 = date(1993, 10, 1)
    var2 = var1 + timedelta(days=90)
    return (
        t["customer"]
        .join(t["orders"], left_on="c_custkey", right_on="o_custkey")
        .join(t["lineitem"], left_on="o_orderkey", right_on="l_orderkey")
        .join(t["nation"], left_on="c_nationkey", right_on="n_nationkey")
        .filter((pl.col("o_orderdate") >= var1) & (pl.col("o_orderdate") < var2))
        .filter(pl.col("l_returnflag") == "R")
        .with_columns(
            (pl.col("l_extendedprice") * (1 - pl.col("l_discount"))).alias("revenue")
        )
        .group_by(
            "c_custkey",
            "c_name",
            "c_acctbal",
            "c_phone",
            "n_name",
            "c_address",
            "c_comment",
        )
        .agg(pl.sum("revenue"))
        .select(
            "c_custkey",
            "c_name",
            "revenue",
            "c_acctbal",
            "n_name",
            "c_address",
            "c_phone",
            "c_comment",
        )
        .sort("revenue", descending=True)
        .limit(20)
    )


def q11(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Important stock identification: parts in GERMANY whose total inventory
    # value exceeds 0.0001 of the country-wide total.
    var1 = "GERMANY"
    var2 = 0.0001

    q = (
        t["partsupp"]
        .join(t["supplier"], left_on="ps_suppkey", right_on="s_suppkey")
        .join(t["nation"], left_on="s_nationkey", right_on="n_nationkey")
        .filter(pl.col("n_name") == var1)
        .with_columns(
            (pl.col("ps_supplycost") * pl.col("ps_availqty")).alias("value")
        )
    )
    # Country-wide total inventory value * threshold.
    threshold = q.select((pl.sum("value") * var2).alias("threshold"))

    return (
        q.group_by("ps_partkey")
        .agg(pl.sum("value"))
        .join(threshold, how="cross")
        .filter(pl.col("value") > pl.col("threshold"))
        .select("ps_partkey", "value")
        .sort("value", descending=True)
    )


def q12(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Shipping modes and order priority: counts of high- and low-priority
    # orders for MAIL/SHIP shipments received in 1994.
    var1 = "MAIL"
    var2 = "SHIP"
    var3 = date(1994, 1, 1)
    var4 = var3 + timedelta(days=365)
    return (
        t["orders"]
        .join(t["lineitem"], left_on="o_orderkey", right_on="l_orderkey")
        .filter(pl.col("l_shipmode").is_in([var1, var2]))
        .filter(pl.col("l_commitdate") < pl.col("l_receiptdate"))
        .filter(pl.col("l_shipdate") < pl.col("l_commitdate"))
        .filter((pl.col("l_receiptdate") >= var3) & (pl.col("l_receiptdate") < var4))
        .group_by("l_shipmode")
        .agg(
            pl.when(pl.col("o_orderpriority").is_in(["1-URGENT", "2-HIGH"]))
            .then(1)
            .otherwise(0)
            .sum()
            .alias("high_line_count"),
            pl.when(~pl.col("o_orderpriority").is_in(["1-URGENT", "2-HIGH"]))
            .then(1)
            .otherwise(0)
            .sum()
            .alias("low_line_count"),
        )
        .sort("l_shipmode")
    )


def q13(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Customer distribution: distribution of customers by the number of orders
    # they placed, excluding orders matching "%special%requests%".
    var1 = "special"
    var2 = "requests"
    orders = t["orders"].filter(
        ~pl.col("o_comment").str.contains(f"{var1}.*{var2}")
    )
    return (
        t["customer"]
        .join(orders, left_on="c_custkey", right_on="o_custkey", how="left")
        .group_by("c_custkey")
        .agg(pl.col("o_orderkey").count().alias("c_count"))
        .group_by("c_count")
        .agg(pl.len().alias("custdist"))
        .sort(["custdist", "c_count"], descending=[True, True])
    )


def q14(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Promotion effect: percentage of revenue from promotional parts among
    # items shipped in September 1995.
    var1 = date(1995, 9, 1)
    var2 = var1 + timedelta(days=30)
    return (
        t["lineitem"]
        .join(t["part"], left_on="l_partkey", right_on="p_partkey")
        .filter((pl.col("l_shipdate") >= var1) & (pl.col("l_shipdate") < var2))
        .select(
            (
                100.00
                * pl.when(pl.col("p_type").str.starts_with("PROMO"))
                .then(pl.col("l_extendedprice") * (1 - pl.col("l_discount")))
                .otherwise(0)
                .sum()
                / (pl.col("l_extendedprice") * (1 - pl.col("l_discount"))).sum()
            )
            .alias("promo_revenue")
        )
    )


def q15(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Top supplier: supplier(s) contributing the most revenue from shipments
    # in Q3 1996.
    var1 = date(1996, 1, 1)
    var2 = var1 + timedelta(days=90)

    revenue = (
        t["lineitem"]
        .filter((pl.col("l_shipdate") >= var1) & (pl.col("l_shipdate") < var2))
        .group_by("l_suppkey")
        .agg(
            (pl.col("l_extendedprice") * (1 - pl.col("l_discount")))
            .sum()
            .alias("total_revenue")
        )
        .select(pl.col("l_suppkey").alias("supplier_no"), "total_revenue")
    )
    max_revenue = revenue.select(pl.max("total_revenue").alias("total_revenue"))

    return (
        t["supplier"]
        .join(revenue, left_on="s_suppkey", right_on="supplier_no")
        .join(max_revenue, on="total_revenue")
        .select("s_suppkey", "s_name", "s_address", "s_phone", "total_revenue")
        .sort("s_suppkey")
    )


def q16(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Parts/supplier relationship: count distinct suppliers per brand/type/size
    # combination, excluding Brand#45, MEDIUM POLISHED types, and complaint
    # suppliers.
    var1 = "Brand#45"

    # Suppliers with a complaint in their comment are excluded.
    complaint_suppliers = (
        t["supplier"]
        .filter(
            pl.col("s_comment").str.contains("Customer.*Complaints")
        )
        .select("s_suppkey")
    )

    return (
        t["part"]
        .join(t["partsupp"], left_on="p_partkey", right_on="ps_partkey")
        .filter(pl.col("p_brand") != var1)
        .filter(~pl.col("p_type").str.starts_with("MEDIUM POLISHED"))
        .filter(pl.col("p_size").is_in([49, 14, 23, 45, 19, 3, 36, 9]))
        .join(
            complaint_suppliers,
            left_on="ps_suppkey",
            right_on="s_suppkey",
            how="anti",
        )
        .group_by("p_brand", "p_type", "p_size")
        .agg(pl.col("ps_suppkey").n_unique().alias("supplier_cnt"))
        .sort(
            ["supplier_cnt", "p_brand", "p_type", "p_size"],
            descending=[True, False, False, False],
        )
    )


def q17(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Small-quantity-order revenue: average yearly revenue lost if orders below
    # 20% of average quantity for Brand#23 MED BOX parts were not filled.
    var1 = "Brand#23"
    var2 = "MED BOX"

    part = t["part"].filter(
        (pl.col("p_brand") == var1) & (pl.col("p_container") == var2)
    )
    # Per-part threshold = 0.2 * average quantity of that part.
    avg_qty = (
        t["lineitem"]
        .join(part, left_on="l_partkey", right_on="p_partkey")
        .group_by("l_partkey")
        .agg((0.2 * pl.mean("l_quantity")).alias("avg_quantity"))
        .select(pl.col("l_partkey").alias("key"), "avg_quantity")
    )

    return (
        t["lineitem"]
        .join(part, left_on="l_partkey", right_on="p_partkey")
        .join(avg_qty, left_on="l_partkey", right_on="key")
        .filter(pl.col("l_quantity") < pl.col("avg_quantity"))
        .select((pl.sum("l_extendedprice") / 7.0).round(2).alias("avg_yearly"))
    )


def q18(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Large volume customer: orders whose total quantity exceeds 300, listing
    # the customer and order details.
    var1 = 300
    big_orders = (
        t["lineitem"]
        .group_by("l_orderkey")
        .agg(pl.sum("l_quantity").alias("sum_quantity"))
        .filter(pl.col("sum_quantity") > var1)
    )
    return (
        t["orders"]
        .join(big_orders, left_on="o_orderkey", right_on="l_orderkey", how="semi")
        .join(t["customer"], left_on="o_custkey", right_on="c_custkey")
        .join(t["lineitem"], left_on="o_orderkey", right_on="l_orderkey")
        .group_by(
            "c_name",
            "o_custkey",
            "o_orderkey",
            "o_orderdate",
            "o_totalprice",
        )
        .agg(pl.sum("l_quantity").alias("col6"))
        .select(
            "c_name",
            pl.col("o_custkey").alias("c_custkey"),
            pl.col("o_orderkey"),
            pl.col("o_orderdate").alias("o_orderdat"),
            "o_totalprice",
            pl.col("col6"),
        )
        .sort(["o_totalprice", "o_orderdat"], descending=[True, False])
        .limit(100)
    )


def q19(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Discounted revenue: revenue across three specific brand/container/size
    # and quantity bands, for air-shipped, in-person-delivered parts.
    return (
        t["part"]
        .join(t["lineitem"], left_on="p_partkey", right_on="l_partkey")
        .filter(pl.col("l_shipmode").is_in(["AIR", "AIR REG"]))
        .filter(pl.col("l_shipinstruct") == "DELIVER IN PERSON")
        .filter(
            (
                (pl.col("p_brand") == "Brand#12")
                & pl.col("p_container").is_in(
                    ["SM CASE", "SM BOX", "SM PACK", "SM PKG"]
                )
                & (pl.col("l_quantity").is_between(1, 11))
                & (pl.col("p_size").is_between(1, 5))
            )
            | (
                (pl.col("p_brand") == "Brand#23")
                & pl.col("p_container").is_in(
                    ["MED BAG", "MED BOX", "MED PKG", "MED PACK"]
                )
                & (pl.col("l_quantity").is_between(10, 20))
                & (pl.col("p_size").is_between(1, 10))
            )
            | (
                (pl.col("p_brand") == "Brand#34")
                & pl.col("p_container").is_in(
                    ["LG CASE", "LG BOX", "LG PACK", "LG PKG"]
                )
                & (pl.col("l_quantity").is_between(20, 30))
                & (pl.col("p_size").is_between(1, 15))
            )
        )
        .select(
            (pl.col("l_extendedprice") * (1 - pl.col("l_discount")))
            .sum()
            .round(2)
            .alias("revenue")
        )
    )


def q20(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Potential part promotion: CANADA suppliers holding surplus stock (more
    # than 50% of 1994 sales) of parts whose name starts with "forest".
    var1 = date(1994, 1, 1)
    var2 = var1 + timedelta(days=365)
    var3 = "CANADA"
    var4 = "forest"

    # Sum of qualifying-part quantities shipped per (part, supplier) in 1994.
    qty_shipped = (
        t["lineitem"]
        .filter((pl.col("l_shipdate") >= var1) & (pl.col("l_shipdate") < var2))
        .group_by("l_partkey", "l_suppkey")
        .agg((pl.sum("l_quantity") * 0.5).alias("sum_qty"))
    )

    forest_parts = t["part"].filter(pl.col("p_name").str.starts_with(var4)).select(
        "p_partkey"
    )

    excess_partsupp = (
        t["partsupp"]
        .join(forest_parts, left_on="ps_partkey", right_on="p_partkey", how="semi")
        .join(
            qty_shipped,
            left_on=["ps_partkey", "ps_suppkey"],
            right_on=["l_partkey", "l_suppkey"],
        )
        .filter(pl.col("ps_availqty") > pl.col("sum_qty"))
        .select("ps_suppkey")
        .unique()
    )

    return (
        t["supplier"]
        .join(t["nation"], left_on="s_nationkey", right_on="n_nationkey")
        .filter(pl.col("n_name") == var3)
        .join(excess_partsupp, left_on="s_suppkey", right_on="ps_suppkey", how="semi")
        .select("s_name", "s_address")
        .sort("s_name")
    )


def q21(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Suppliers who kept orders waiting: SAUDI ARABIA suppliers who were the
    # sole late shipper on multi-supplier orders.
    var1 = "SAUDI ARABIA"

    # Orders that have more than one distinct supplier.
    l1 = t["lineitem"].group_by("l_orderkey").agg(
        pl.col("l_suppkey").n_unique().alias("n_supp_by_order")
    )
    multi_supplier = l1.filter(pl.col("n_supp_by_order") > 1)

    # Late lineitems (receipt after commit) on those orders.
    late = (
        t["lineitem"]
        .filter(pl.col("l_receiptdate") > pl.col("l_commitdate"))
        .group_by("l_orderkey")
        .agg(pl.col("l_suppkey").n_unique().alias("n_supp_late"))
    )

    return (
        t["lineitem"]
        .filter(pl.col("l_receiptdate") > pl.col("l_commitdate"))
        .join(multi_supplier, on="l_orderkey", how="semi")
        .join(late, on="l_orderkey")
        # Exactly one supplier was late on the order -> that supplier is at fault.
        .filter(pl.col("n_supp_late") == 1)
        .join(t["supplier"], left_on="l_suppkey", right_on="s_suppkey")
        .join(t["nation"], left_on="s_nationkey", right_on="n_nationkey")
        .filter(pl.col("n_name") == var1)
        .join(t["orders"], left_on="l_orderkey", right_on="o_orderkey")
        .filter(pl.col("o_orderstatus") == "F")
        .group_by("s_name")
        .agg(pl.len().alias("numwait"))
        .sort(["numwait", "s_name"], descending=[True, False])
        .limit(100)
    )


def q22(t: dict[str, pl.LazyFrame]) -> pl.LazyFrame:
    # Global sales opportunity: customers with above-average balances in
    # selected country codes who have placed no orders.
    country_codes = ["13", "31", "23", "29", "30", "18", "17"]

    customer = t["customer"].with_columns(
        pl.col("c_phone").str.slice(0, 2).alias("cntrycode")
    ).filter(pl.col("cntrycode").is_in(country_codes))

    # Average positive balance among the selected-country customers.
    avg_balance = (
        customer.filter(pl.col("c_acctbal") > 0.0)
        .select(pl.mean("c_acctbal").alias("avg_acctbal"))
    )

    # Customers who have placed no orders.
    customers_no_orders = customer.join(
        t["orders"], left_on="c_custkey", right_on="o_custkey", how="anti"
    )

    return (
        customers_no_orders.join(avg_balance, how="cross")
        .filter(pl.col("c_acctbal") > pl.col("avg_acctbal"))
        .group_by("cntrycode")
        .agg(
            pl.len().alias("numcust"),
            pl.sum("c_acctbal").alias("totacctbal"),
        )
        .sort("cntrycode")
    )


QUERIES: dict[str, Callable[[dict[str, pl.LazyFrame]], pl.LazyFrame]] = {
    "q01": q01,
    "q02": q02,
    "q03": q03,
    "q04": q04,
    "q05": q05,
    "q06": q06,
    "q07": q07,
    "q08": q08,
    "q09": q09,
    "q10": q10,
    "q11": q11,
    "q12": q12,
    "q13": q13,
    "q14": q14,
    "q15": q15,
    "q16": q16,
    "q17": q17,
    "q18": q18,
    "q19": q19,
    "q20": q20,
    "q21": q21,
    "q22": q22,
}
