from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, sha2, concat_ws, coalesce,
    current_timestamp, to_date, year, month, dayofmonth,
    datediff, expr, sequence, explode
)

SILVER_PATH = "hdfs://localhost:9000/user/datathon/silver"
GOLD_PATH = "hdfs://localhost:9000/user/datathon/gold"

spark = (
    SparkSession.builder
    .appName("datathon_silver_to_gold_star_schema")
    .config("spark.driver.memory", "3g")
    .config("spark.executor.memory", "3g")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

def read_silver(table):
    return spark.read.parquet(f"{SILVER_PATH}/{table}")

def write_gold(df, table):
    df.write.mode("overwrite").format("parquet").save(f"{GOLD_PATH}/{table}")

def sk(*cols):
    return sha2(concat_ws("||", *[coalesce(col(c).cast("string"), lit("__NULL__")) for c in cols]), 256)

# =====================================================
# DIM DATE
# =====================================================

date_ranges = []

for table, date_col in [
    ("orders", "order_date"),
    ("shipments", "ship_date"),
    ("returns", "return_date"),
    ("reviews", "review_date"),
    ("sales", "date"),
    ("inventory", "snapshot_date"),
    ("web_traffic", "date"),
]:
    df = read_silver(table).select(col(date_col).alias("d")).where(col(date_col).isNotNull())
    date_ranges.append(df)

all_dates = date_ranges[0]
for d in date_ranges[1:]:
    all_dates = all_dates.unionByName(d)

bounds = all_dates.agg({"d": "min"}).collect()[0][0], all_dates.agg({"d": "max"}).collect()[0][0]

dim_date = (
    spark.createDataFrame([(bounds[0], bounds[1])], ["start_date", "end_date"])
    .select(explode(sequence(col("start_date"), col("end_date"), expr("interval 1 day"))).alias("full_date"))
    .withColumn("date_key", expr("date_format(full_date, 'yyyyMMdd')").cast("int"))
    .withColumn("year", year(col("full_date")))
    .withColumn("month", month(col("full_date")))
    .withColumn("day", dayofmonth(col("full_date")))
    .withColumn("quarter", expr("quarter(full_date)"))
    .withColumn("day_of_week", expr("dayofweek(full_date)"))
    .withColumn("week_of_year", expr("weekofyear(full_date)"))
    .withColumn("is_weekend", expr("case when dayofweek(full_date) in (1,7) then 1 else 0 end"))
)

write_gold(dim_date, "dim_date")

# =====================================================
# DIM PRODUCT - SCD2 CURRENT VERSION
# =====================================================

products = read_silver("products")

dim_product = (
    products
    .dropDuplicates(["product_id"])
    .withColumn("product_sk", sk("product_id", "product_name", "category", "segment", "size", "color", "price", "cogs"))
    .withColumn("gross_margin", expr("case when price is not null and price > 0 and cogs is not null then (price - cogs) / price else null end"))
    .withColumn("effective_from", current_timestamp())
    .withColumn("effective_to", lit(None).cast("timestamp"))
    .withColumn("is_current", lit(1))
    .select(
        "product_sk",
        "product_id",
        "product_name",
        "category",
        "segment",
        "size",
        "color",
        "price",
        "cogs",
        "gross_margin",
        "effective_from",
        "effective_to",
        "is_current"
    )
)

write_gold(dim_product, "dim_product")

# =====================================================
# DIM CUSTOMER - SCD2 CURRENT VERSION
# =====================================================

customers = read_silver("customers")

dim_customer = (
    customers
    .dropDuplicates(["customer_id"])
    .withColumn("customer_sk", sk("customer_id", "zip", "city", "signup_date", "gender", "age_group", "acquisition_channel"))
    .withColumn("effective_from", current_timestamp())
    .withColumn("effective_to", lit(None).cast("timestamp"))
    .withColumn("is_current", lit(1))
    .select(
        "customer_sk",
        "customer_id",
        "zip",
        "city",
        "signup_date",
        "gender",
        "age_group",
        "acquisition_channel",
        "effective_from",
        "effective_to",
        "is_current"
    )
)

write_gold(dim_customer, "dim_customer")

# =====================================================
# DIM GEOGRAPHY
# =====================================================

geography = read_silver("geography")

dim_geography = (
    geography
    .dropDuplicates(["zip"])
    .withColumn("geography_sk", sk("zip", "city", "region", "district"))
    .select(
        "geography_sk",
        "zip",
        "city",
        "region",
        "district"
    )
)

write_gold(dim_geography, "dim_geography")

# =====================================================
# DIM PROMOTION - SCD2 CURRENT VERSION
# =====================================================

promotions = read_silver("promotions")

dim_promotion = (
    promotions
    .dropDuplicates(["promo_id"])
    .withColumn("promotion_sk", sk("promo_id", "promo_name", "promo_type", "discount_value", "start_date", "end_date", "applicable_category", "promo_channel", "stackable_flag", "min_order_value"))
    .withColumn("effective_from", current_timestamp())
    .withColumn("effective_to", lit(None).cast("timestamp"))
    .withColumn("is_current", lit(1))
    .select(
        "promotion_sk",
        "promo_id",
        "promo_name",
        "promo_type",
        "discount_value",
        "start_date",
        "end_date",
        "applicable_category",
        "promo_channel",
        "stackable_flag",
        "min_order_value",
        "effective_from",
        "effective_to",
        "is_current"
    )
)

write_gold(dim_promotion, "dim_promotion")

# =====================================================
# FACT ORDER ITEMS
# grain: 1 product line in 1 order
# =====================================================

orders = read_silver("orders")
order_items = read_silver("order_items")

fact_order_items = (
    order_items.alias("oi")
    .join(
        orders.select(
            "order_id",
            "order_date",
            "customer_id",
            "zip",
            "order_status",
            "payment_method",
            "device_type",
            "order_source"
        ).alias("o"),
        "order_id",
        "left"
    )
    .withColumn("fact_order_item_sk", sk("order_id", "product_id", "promo_id", "promo_id_2"))
    .withColumn("order_date_key", expr("date_format(order_date, 'yyyyMMdd')").cast("int"))
    .withColumn("gross_sales", expr("case when quantity is not null and unit_price is not null then quantity * unit_price + coalesce(discount_amount, 0) else null end"))
    .withColumn("net_sales", expr("case when quantity is not null and unit_price is not null then quantity * unit_price else null end"))
    .select(
        "fact_order_item_sk",
        "order_id",
        "product_id",
        "customer_id",
        "zip",
        "promo_id",
        "promo_id_2",
        "order_date_key",
        "quantity",
        "unit_price",
        "discount_amount",
        "gross_sales",
        "net_sales",
        "order_status",
        "payment_method",
        "device_type",
        "order_source"
    )
)

write_gold(fact_order_items, "fact_order_items")

# =====================================================
# FACT PAYMENTS
# =====================================================

payments = read_silver("payments")

fact_payments = (
    payments
    .withColumn("fact_payment_sk", sk("order_id"))
    .select(
        "fact_payment_sk",
        "order_id",
        "payment_method",
        "payment_value",
        "installments"
    )
)

write_gold(fact_payments, "fact_payments")

# =====================================================
# FACT SHIPMENTS
# =====================================================

shipments = read_silver("shipments")

fact_shipments = (
    shipments
    .withColumn("fact_shipment_sk", sk("order_id"))
    .withColumn("ship_date_key", expr("date_format(ship_date, 'yyyyMMdd')").cast("int"))
    .withColumn("delivery_date_key", expr("date_format(delivery_date, 'yyyyMMdd')").cast("int"))
    .withColumn(
        "delivery_days",
        expr("case when ship_date is not null and delivery_date is not null then datediff(delivery_date, ship_date) else null end")
    )
    .select(
        "fact_shipment_sk",
        "order_id",
        "ship_date_key",
        "delivery_date_key",
        "shipping_fee",
        "delivery_days"
    )
)

write_gold(fact_shipments, "fact_shipments")

# =====================================================
# FACT RETURNS
# =====================================================

returns = read_silver("returns")

fact_returns = (
    returns
    .withColumn("fact_return_sk", sk("return_id"))
    .withColumn("return_date_key", expr("date_format(return_date, 'yyyyMMdd')").cast("int"))
    .select(
        "fact_return_sk",
        "return_id",
        "order_id",
        "product_id",
        "return_date_key",
        "return_reason",
        "return_quantity",
        "refund_amount"
    )
)

write_gold(fact_returns, "fact_returns")

# =====================================================
# FACT REVIEWS
# =====================================================

reviews = read_silver("reviews")

fact_reviews = (
    reviews
    .withColumn("fact_review_sk", sk("review_id"))
    .withColumn("review_date_key", expr("date_format(review_date, 'yyyyMMdd')").cast("int"))
    .select(
        "fact_review_sk",
        "review_id",
        "order_id",
        "product_id",
        "customer_id",
        "review_date_key",
        "rating",
        "review_title"
    )
)

write_gold(fact_reviews, "fact_reviews")

# =====================================================
# FACT SALES DAILY
# =====================================================

sales = read_silver("sales")

fact_sales_daily = (
    sales
    .withColumn("fact_sales_daily_sk", sk("date"))
    .withColumn("date_key", expr("date_format(date, 'yyyyMMdd')").cast("int"))
    .withColumn("gross_profit", expr("case when revenue is not null and cogs is not null then revenue - cogs else null end"))
    .withColumn("gross_margin", expr("case when revenue is not null and revenue > 0 and cogs is not null then (revenue - cogs) / revenue else null end"))
    .select(
        "fact_sales_daily_sk",
        "date_key",
        "revenue",
        "cogs",
        "gross_profit",
        "gross_margin"
    )
)

write_gold(fact_sales_daily, "fact_sales_daily")

# =====================================================
# FACT INVENTORY MONTHLY
# =====================================================

inventory = read_silver("inventory")

fact_inventory_monthly = (
    inventory
    .withColumn("fact_inventory_monthly_sk", sk("snapshot_date", "product_id"))
    .withColumn("snapshot_date_key", expr("date_format(snapshot_date, 'yyyyMMdd')").cast("int"))
    .select(
        "fact_inventory_monthly_sk",
        "snapshot_date_key",
        "product_id",
        "stock_on_hand",
        "units_received",
        "units_sold",
        "stockout_days",
        "days_of_supply",
        "fill_rate",
        "stockout_flag",
        "overstock_flag",
        "reorder_flag",
        "sell_through_rate"
    )
)

write_gold(fact_inventory_monthly, "fact_inventory_monthly")

# =====================================================
# FACT WEB TRAFFIC DAILY
# =====================================================

web_traffic = read_silver("web_traffic")

fact_web_traffic_daily = (
    web_traffic
    .withColumn("fact_web_traffic_daily_sk", sk("date", "traffic_source"))
    .withColumn("date_key", expr("date_format(date, 'yyyyMMdd')").cast("int"))
    .select(
        "fact_web_traffic_daily_sk",
        "date_key",
        "traffic_source",
        "sessions",
        "unique_visitors",
        "page_views",
        "bounce_rate",
        "avg_session_duration_sec"
    )
)

write_gold(fact_web_traffic_daily, "fact_web_traffic_daily")

print("DONE: Silver to Gold star schema completed.")
spark.stop()
