from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# CHAPTER 5 — GOLD: the temporal join, the SCD2 chapter's payoff. One fact, one row
# per sale, carrying the customer attributes valid AT THE SALE'S DATE. The gold
# tier reads SILVER, never bronze (v1 doctrine), and drops the plumber's columns
# (_rescued_data, ingestion_time, load_date, source_file_path) — gold is for the
# business. Revenue (total_price) passes through UNTOUCHED: the fact must always
# sum to silver's total, whatever the join does.
#
# THE DESIGN PROBLEM this file answers: every sale (2019-08-02 .. 2020-02-28)
# predates the dimension's entire history (first __START_AT = 2020-03-01 09:00) —
# the strict temporal predicate matches ZERO of 360 rows. A warehouse hits this
# whenever a dimension pipeline starts "now" while facts go back years. The rule
# (user-designed, chapter-5 kickoff):
#
#   join_basis = 'temporal'  — sale date inside a version window (the dimension's
#                              native rule; 0 rows today, will carry future sales)
#            = 'fallback'    — customer EXISTS in the dimension but no version is
#                              valid at the sale date → use the EARLIEST known
#                              version (best-known-state proxy; 287 rows today)
#            = 'none'        — customer not in the dimension at all → NULL attrs,
#                              the sale keeps its row and identity (73 rows, 19
#                              customers, including the top spender)
#
# Resolution happens at the (customer_id, order_date) grain — a version's validity
# depends only on the customer and the date — then joins back to the fact rows.


@dp.materialized_view(
    name="gold_sales_sdp",
    comment="Gold fact: one row per sale, customer attributes valid at its date. join_basis = temporal | fallback (earliest known version) | none (customer not in dimension). Revenue passes through: SUM(total_price) always equals silver's total.",
)
def gold_sales_sdp():
    sales = spark.read.table("workspace.default.silver_sales_sdp").alias("s")
    dim = spark.read.table("workspace.default.silver_customers_sdp").alias("c")

    attrs = ["city", "region", "loyalty_segment", "__START_AT"]

    # Every distinct (customer, date) the fact will need resolved.
    pairs = sales.select("customer_id", "order_date").distinct().alias("p")

    # RULE 1 — strict temporal: date inside the version window. NULL __END_AT = the
    # open version. Inner join: pairs that fail rule 1 fall through to rule 2.
    strict = (
        pairs.join(
            dim,
            (F.col("p.customer_id") == F.col("c.customer_id"))
            & (F.col("p.order_date") >= F.col("c.__START_AT"))
            & ((F.col("p.order_date") < F.col("c.__END_AT")) | F.col("c.__END_AT").isNull()),
            "inner",
        )
        .select(
            F.col("p.customer_id").alias("customer_id"),
            F.col("p.order_date").alias("order_date"),
            *[F.col("c." + a) for a in attrs],
            F.lit("temporal").alias("join_basis"),
        )
    )

    # RULE 2 — earliest known version per customer: row_number over __START_AT.
    # The best-known-state proxy for times before the dimension's history begins.
    earliest = (
        dim.withColumn("rn", F.row_number().over(Window.partitionBy("customer_id").orderBy("__START_AT")))
        .where(F.col("rn") == 1)
        .select(
            # key renamed so no column name collides in the fallback join below —
            # ambiguous unqualified references are how joins like this die.
            F.col("customer_id").alias("dim_customer_id"),
            *[F.col(a) for a in attrs],
        )
    )

    # Pairs rule 1 missed: left_anti against strict, then left-join earliest.
    # Customers absent from the dimension stay (NULL attrs) — join_basis 'none'.
    fallback = (
        pairs.join(strict.select("customer_id", "order_date"), ["customer_id", "order_date"], "left_anti")
        .join(earliest, F.col("customer_id") == F.col("dim_customer_id"), "left")
        .select(
            F.col("customer_id"),
            F.col("order_date"),
            *[F.col(a) for a in attrs],
            F.when(F.col("__START_AT").isNull(), F.lit("none"))
             .otherwise(F.lit("fallback"))
             .alias("join_basis"),
        )
    )

    resolutions = strict.unionByName(fallback)

    # THE FACT — every sale, left-joined to its resolved version. Belt and
    # suspenders: if a pair somehow missed both rules, join_basis coalesces to
    # 'none' rather than dropping the sale. The fact NEVER loses rows.
    return (
        sales.join(resolutions.alias("r"), ["customer_id", "order_date"], "left")
        .select(
            "customer_id",
            "customer_name",
            "product_name",
            "product_category",
            "product",
            "order_date",
            "total_price",
            "line_no",
            F.col("r.city").alias("customer_city"),
            F.col("r.region").alias("customer_region"),
            F.col("r.loyalty_segment").alias("customer_loyalty_segment"),
            F.coalesce(F.col("r.join_basis"), F.lit("none")).alias("join_basis"),
        )
    )
