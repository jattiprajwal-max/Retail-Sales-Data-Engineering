from pyspark import pipelines as dp
from pyspark.sql import functions as F


# CHAPTER 5 — GOLD AGGREGATES: the cuts above the fact. Both read the GOLD FACT
# (never silver directly) — one direction of dependency: silver → gold fact →
# aggregates. Each MV is one grain, per v1 doctrine. The fact already resolved
# the customer version per sale, so these are plain GROUP BYs over temporally
# correct columns — new sales flow into the cuts automatically.
#
# HONESTY RULES (user-designed, chapter 5):
#   * The 73 'none' rows (customers absent from the dimension, 600,251 revenue)
#     are EXCLUDED by design — the names say known_customer_… because the totals
#     deliberately sum to 2,135,775, NOT the fact's 2,736,026.
#   * The region cut keeps a visible NULL group: the dimension's region column
#     is sparse (153 of 287 known rows have no region). Hiding it would move the
#     dishonesty one table over.
#   * Consequence of the fallback rule: the cuts describe customers at their
#     EARLIEST known state — VASQUEZ's sales count in segment 0 even though she
#     is segment 4 today. "As of the sale date," honestly approximated.
#
# Segment cut: known_customer_revenue_by_segment — fact filtered join_basis != 'none',
#   grouped by customer_loyalty_segment: sales_rows, known_customer_revenue, customers.
# Region cut: known_customer_revenue_by_region — same filter, grouped by
#   customer_region (NULL group kept, documented).


@dp.materialized_view(
    name="known_customer_revenue_by_segment",
    comment="Revenue by loyalty segment, known-dimension customers only (join_basis != 'none'). Sums to 2,135,775 — NOT the fact's 2,736,026: the 73 'none' rows are excluded by design. Segments reflect the customer's earliest known version (fallback rule).",
)
def known_customer_revenue_by_segment():
    fact = spark.read.table("workspace.default.gold_sales_sdp")
    return (
        fact.where(F.col("join_basis") != "none")
        .groupBy("customer_loyalty_segment")
        .agg(
            F.count(F.lit(1)).alias("sales_rows"),
            F.sum("total_price").alias("known_customer_revenue"),
            F.countDistinct("customer_id").alias("customers"),
        )
    )


@dp.materialized_view(
    name="known_customer_revenue_by_region",
    comment="Revenue by region, known-dimension customers only (join_basis != 'none'). NULL region kept as a visible group — the dimension's region column is sparse upstream (153 of 287 rows). Sums to 2,135,775, excluding the 73 'none' rows by design.",
)
def known_customer_revenue_by_region():
    fact = spark.read.table("workspace.default.gold_sales_sdp")
    return (
        fact.where(F.col("join_basis") != "none")
        .groupBy("customer_region")
        .agg(
            F.count(F.lit(1)).alias("sales_rows"),
            F.sum("total_price").alias("known_customer_revenue"),
            F.countDistinct("customer_id").alias("customers"),
        )
    )
