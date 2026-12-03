from pyspark import pipelines as dp
from pyspark.sql import functions as F


# CHAPTER 4 — the customers feed: keyed change events (op: I/U/D) arriving as CSV
# in the volume landing zone. Bronze takes EVERYTHING (inserts, updates, deletes
# alike) — deleting rows at bronze would be deciding truth before silver's CDC
# flow gets to order the events by changed_at.


@dp.table(
    name="bronze_customers_sdp",
    comment="Bronze customers ingested from CSV files via Auto Loader",
)
@dp.expect("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect("valid_customer_name", "customer_name IS NOT NULL")
def bronze_customers_sdp():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .load("/Volumes/workspace/default/retail_landing/customers/")
        .withColumn("ingestion_time", F.current_timestamp())
        .withColumn("load_date", F.current_date())
        .withColumn("source_file_path", F.col("_metadata.file_path"))
    )
