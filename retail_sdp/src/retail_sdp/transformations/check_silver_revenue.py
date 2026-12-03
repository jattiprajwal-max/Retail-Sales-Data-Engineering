import dlt
from pyspark.sql import functions as F


@dlt.materialized_view(
    name="check_silver_revenue",
    private=True,
    refresh_policy="incremental",
)
@dlt.expect_or_fail(
    "daily_revenue_reconciles",
    "silver_rev = source_rev",
)
def check_silver_revenue():
    # CHAPTER 6 CONTRACT UPDATE (2026-12-02): silver has a second, DECLARED ingress —
    # the exam channel (landing-zone files named *chapter6*), which the source table
    # knows nothing about. The tripwire reconciles SOURCE-BORNE silver rows only;
    # the marker IS the contract: a rogue file calling itself 'chapter6' would evade
    # the wire. Every other row keeps the full fatal force of expect_or_fail.
    silver = (
        spark.read.table("silver_sales_sdp")
        # NULL path counts as source-borne (stays on the wire); only declared exam files skip it
        .where(~F.coalesce(F.col("source_file_path"), F.lit("")).like("%chapter6%"))
        .groupBy("order_date")
        .agg(F.sum("total_price").alias("silver_rev")
    ))

    # Adjust "revenue" if the source sales column has a different name
    src = (
        spark.read.table("databricks_simulated_retail_customer_data.v01.sales")
        .groupBy("order_date")
        .agg(F.sum("total_price").alias("source_rev")
    ))

    # Full outer join so a day present on only one side still shows up.
    # Coalesce NULLs to 0 so an absent day fails the expectation as 0 != rev,
    # rather than silently vanishing from an inner join.
    return (
        silver.join(src, on="order_date", how="full_outer")
        .select(
            "order_date",
            F.coalesce(F.col("silver_rev"), F.lit(0)).alias("silver_rev"),
            F.coalesce(F.col("source_rev"), F.lit(0)).alias("source_rev")))