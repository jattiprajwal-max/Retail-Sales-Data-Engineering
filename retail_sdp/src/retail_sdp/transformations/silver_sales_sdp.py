from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


@dp.materialized_view(
    name="silver_sales_sdp",
    comment="Silver sales truth layer: identity for keyless rows (business content + line_no) — re-deliveries collapse, genuine lookalike pairs survive",
)
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_drop("valid_order_date", "order_date IS NOT NULL")
@dp.expect_or_drop("valid_total_price", "total_price > 0")
@dp.expect_or_drop("valid_customer_name", "customer_name IS NOT NULL")

def silver_sales_sdp():
    # MVs are BATCH on purpose: silver is a deterministic function of ALL of bronze,
    # so it reads the FULL table (spark.read, never readStream) every refresh.
    bronze = spark.read.table("bronze_sales_sdp")

    biz = ["customer_id", "customer_name", "product_name", "order_date",
           "product_category", "product", "total_price"]

    # line_no = copy number WITHIN ONE DELIVERY: partition by content AND the file it came from
    #   (SDP bronze names its provenance column source_file_path — the one line changed from 4B)
    w = Window.partitionBy(biz + ["source_file_path"]).orderBy("ingestion_time")

    return (
        bronze
        .withColumn("line_no", F.row_number().over(w))
        .dropDuplicates(biz + ["line_no"])   # collapse re-delivery onto existing keys
    )