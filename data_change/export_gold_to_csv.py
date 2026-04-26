from pyspark.sql import SparkSession

GOLD_PATH = "hdfs://localhost:9000/user/datathon/gold"
EXPORT_PATH = "file:///home/dloc/datathon/export_csv"

spark = SparkSession.builder.appName("export_gold_csv").getOrCreate()

tables = [
    "dim_date",
    "dim_product",
    "dim_customer",
    "dim_geography",
    "dim_promotion",
    "fact_order_items",
    "fact_payments",
    "fact_shipments",
    "fact_returns",
    "fact_reviews",
    "fact_sales_daily",
    "fact_inventory_monthly",
    "fact_web_traffic_daily"
]

for t in tables:
    df = spark.read.parquet(f"{GOLD_PATH}/{t}")

    (
        df.coalesce(1)   # 1 file CSV duy nhất
        .write
        .mode("overwrite")
        .option("header", True)
        .csv(f"{EXPORT_PATH}/{t}")
    )

print("DONE EXPORT CSV")
spark.stop()
