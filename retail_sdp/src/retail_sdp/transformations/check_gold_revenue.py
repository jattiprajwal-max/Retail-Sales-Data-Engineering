import dlt
from pyspark.sql import functions as F


@dlt.materialized_view(
    name="check_gold_revenue",
    private=True,
    refresh_policy="incremental",
)
@dlt.expect_or_fail(
    "gold_revenue_reconciles",
    "gold_rev = silver_rev",
)
@dlt.expect_or_fail(
    "gold_row_count_reconciles",
    "gold_rows = silver_rows",
)
def check_gold_revenue():
    # GOLD-TIER TRIPWIRE (2026-12-03): the silver wire checks silver against the
    # SOURCE; this one checks gold against SILVER — the tier boundary gold exists
    # to guarantee. Two fatal contracts, per day:
    #
    #   1. Revenue passes through UNTOUCHED — whatever the temporal join does
    #      (strict, earliest-fallback, none), SUM(total_price) in gold must equal
    #      silver's, day by day. The join may add columns; it may never move money.
    #   2. The fact NEVER loses rows — gold must have exactly as many rows per day
    #      as silver. Row-count reconciliation makes 'the sale keeps its row and
    #      identity' (gold_sales_sdp's belt-and-suspenders rule) a HARD failure,
    #      not a comment.
    #
    # Unlike the silver wire, NO exam-channel exclusion: gold reconciles against
    # silver, and both sides carry every row, exam files included. Full outer join
    # + coalesce to 0, same doctrine as check_silver_revenue — a day on only one
    # side surfaces as 0 != N and fails loudly rather than vanishing in an inner
    # join.
    gold = (
        spark.read.table("gold_sales_sdp")
        .groupBy("order_date")
        .agg(
            F.sum("total_price").alias("gold_rev"),
            F.count(F.lit(1)).alias("gold_rows"),
        ))

    silver = (
        spark.read.table("silver_sales_sdp")
        .groupBy("order_date")
        .agg(
            F.sum("total_price").alias("silver_rev"),
            F.count(F.lit(1)).alias("silver_rows"),
        ))

    return (
        gold.join(silver, on="order_date", how="full_outer")
        .select(
            "order_date",
            F.coalesce(F.col("gold_rev"), F.lit(0)).alias("gold_rev"),
            F.coalesce(F.col("silver_rev"), F.lit(0)).alias("silver_rev"),
            F.coalesce(F.col("gold_rows"), F.lit(0)).alias("gold_rows"),
            F.coalesce(F.col("silver_rows"), F.lit(0)).alias("silver_rows")))