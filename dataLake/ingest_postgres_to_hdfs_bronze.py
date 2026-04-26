from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    current_timestamp,
    current_date,
    year,
    month,
    dayofmonth,
    lit
)

spark = (
    SparkSession.builder
    .appName("datathon_postgres_to_hdfs_bronze")
    .config("spark.driver.memory", "4g")
    .config("spark.executor.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

jdbc_url = "jdbc:postgresql://172.31.64.1:5432/datathon_raw"

jdbc_properties = {
    "user": "postgres",
    "password": "123456",
    "driver": "org.postgresql.Driver"
}

hdfs_bronze_path = "hdfs://localhost:9000/user/datathon/raw"

ingest_batch_id = datetime.now().strftime("%Y%m%d_%H%M%S")

tables = [
    "products",
    "customers",
    "promotions",
    "geography",
    "orders",
    "order_items",
    "payments",
    "shipments",
    "returns",
    "reviews",
    "sales",
    "sample_submission",
    "inventory",
    "web_traffic"
]

for table in tables:
    print(f"Starting ingest table: raw.{table}")

    df = spark.read.jdbc(
        url=jdbc_url,
        table=f"raw.{table}",
        properties=jdbc_properties
    )

    bronze_df = (
        df
        .withColumn("ingest_ts", current_timestamp())
        .withColumn("ingest_date", current_date())
        .withColumn("ingest_year", year(current_date()))
        .withColumn("ingest_month", month(current_date()))
        .withColumn("ingest_day", dayofmonth(current_date()))
        .withColumn("ingest_batch_id", lit(ingest_batch_id))
        .withColumn("source_system", lit("postgresql_pgadmin4"))
        .withColumn("source_schema", lit("raw"))
        .withColumn("source_table", lit(table))
    )

    output_path = f"{hdfs_bronze_path}/{table}"

    (
        bronze_df.write
        .mode("append")
        .format("parquet")
        .partitionBy("ingest_year", "ingest_month", "ingest_day")
        .save(output_path)
    )

    print(f"Finished ingest table: raw.{table} -> {output_path}")

spark.stop()
