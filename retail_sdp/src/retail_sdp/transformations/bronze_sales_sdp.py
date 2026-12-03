from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="bronze_sales_sdp",
    comment="Bronze sales ingested from CSV files via Auto Loader",
)
@dp.expect("valid_order_date", "order_date IS NOT NULL")
@dp.expect("valid_total_price", "total_price > 0")
@dp.expect("valid_customer_name", "customer_name IS NOT NULL")
def bronze_sales_sdp():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .load("/Volumes/workspace/default/retail_landing/sales/")
        .withColumn("ingestion_time", F.current_timestamp())
        .withColumn("load_date", F.current_date())
        .withColumn("source_file_path", F.col("_metadata.file_path"))
    )
