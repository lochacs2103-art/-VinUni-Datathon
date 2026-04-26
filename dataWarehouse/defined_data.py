from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, trim, when, to_date, regexp_extract,
    current_timestamp, datediff, year, month
)
from pyspark.sql.types import IntegerType, DoubleType, StringType

RAW_PATH = "hdfs://localhost:9000/user/datathon/raw"
SILVER_PATH = "hdfs://localhost:9000/user/datathon/silver"

spark = (
    SparkSession.builder
    .appName("datathon_raw_to_silver_full_clean")
    .config("spark.driver.memory", "3g")
    .config("spark.executor.memory", "3g")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

def read_raw(table):
    return spark.read.parquet(f"{RAW_PATH}/{table}")

def write_silver(df, table):
    df.write.mode("overwrite").format("parquet").save(f"{SILVER_PATH}/{table}")

def add_audit(df):
    return df.withColumn("silver_processed_at", current_timestamp())

def clean_string(df, c, allowed_values=None):
    df = df.withColumn(f"{c}_raw", col(c))
    df = df.withColumn(
        f"{c}_null_flag",
        when(col(c).isNull() | (trim(col(c).cast("string")) == ""), lit(1)).otherwise(lit(0))
    )
    df = df.withColumn(
        c,
        when(col(f"{c}_null_flag") == 1, lit(None))
        .otherwise(trim(col(c).cast(StringType())))
    )

    if allowed_values:
        allowed_lower = [x.lower() for x in allowed_values]
        df = df.withColumn(
            f"{c}_invalid_flag",
            when(col(c).isNull(), lit(0))
            .when(trim(col(c).cast("string")).rlike("(?i)^(" + "|".join(allowed_lower) + ")$"), lit(0))
            .otherwise(lit(1))
        )
        df = df.withColumn(
            c,
            when(col(f"{c}_invalid_flag") == 1, lit("UNKNOWN")).otherwise(col(c))
        )
    else:
        df = df.withColumn(f"{c}_invalid_flag", lit(0))

    return df

def clean_int(df, c, min_value=None, max_value=None):
    pattern = r"^-?\d+$"
    df = df.withColumn(f"{c}_raw", col(c))
    df = df.withColumn(
        f"{c}_null_flag",
        when(col(c).isNull() | (trim(col(c).cast("string")) == ""), lit(1)).otherwise(lit(0))
    )
    df = df.withColumn(
        c,
        when(col(f"{c}_null_flag") == 1, lit(None))
        .when(regexp_extract(col(c).cast("string"), pattern, 0) != "", col(c).cast(IntegerType()))
        .otherwise(lit(None))
    )

    invalid_cond = (col(f"{c}_null_flag") == 0) & col(c).isNull()

    if min_value is not None:
        invalid_cond = invalid_cond | ((col(c).isNotNull()) & (col(c) < lit(min_value)))
    if max_value is not None:
        invalid_cond = invalid_cond | ((col(c).isNotNull()) & (col(c) > lit(max_value)))

    df = df.withColumn(f"{c}_invalid_flag", when(invalid_cond, lit(1)).otherwise(lit(0)))
    df = df.withColumn(c, when(col(f"{c}_invalid_flag") == 1, lit(None)).otherwise(col(c)))
    return df

def clean_double(df, c, min_value=None, max_value=None):
    pattern = r"^-?\d+(\.\d+)?$"
    df = df.withColumn(f"{c}_raw", col(c))
    df = df.withColumn(
        f"{c}_null_flag",
        when(col(c).isNull() | (trim(col(c).cast("string")) == ""), lit(1)).otherwise(lit(0))
    )
    df = df.withColumn(
        c,
        when(col(f"{c}_null_flag") == 1, lit(None))
        .when(regexp_extract(col(c).cast("string"), pattern, 0) != "", col(c).cast(DoubleType()))
        .otherwise(lit(None))
    )

    invalid_cond = (col(f"{c}_null_flag") == 0) & col(c).isNull()

    if min_value is not None:
        invalid_cond = invalid_cond | ((col(c).isNotNull()) & (col(c) < lit(min_value)))
    if max_value is not None:
        invalid_cond = invalid_cond | ((col(c).isNotNull()) & (col(c) > lit(max_value)))

    df = df.withColumn(f"{c}_invalid_flag", when(invalid_cond, lit(1)).otherwise(lit(0)))
    df = df.withColumn(c, when(col(f"{c}_invalid_flag") == 1, lit(None)).otherwise(col(c)))
    return df

def clean_date(df, c, min_date="2012-01-01", max_date="2024-12-31"):
    df = df.withColumn(f"{c}_raw", col(c))
    df = df.withColumn(
        f"{c}_null_flag",
        when(col(c).isNull() | (trim(col(c).cast("string")) == ""), lit(1)).otherwise(lit(0))
    )
    df = df.withColumn(
        c,
        when(col(f"{c}_null_flag") == 1, lit(None))
        .otherwise(to_date(col(c).cast("string"), "yyyy-MM-dd"))
    )
    df = df.withColumn(
        f"{c}_invalid_flag",
        when((col(f"{c}_null_flag") == 0) & col(c).isNull(), lit(1)).otherwise(lit(0))
    )
    df = df.withColumn(
        f"{c}_outlier_flag",
        when(col(c).isNull(), lit(0))
        .when((col(c) < lit(min_date)) | (col(c) > lit(max_date)), lit(1))
        .otherwise(lit(0))
    )
    df = df.withColumn(
        c,
        when((col(f"{c}_invalid_flag") == 1) | (col(f"{c}_outlier_flag") == 1), lit(None))
        .otherwise(col(c))
    )
    return df

# PRODUCTS
df = read_raw("products")
df = clean_int(df, "product_id", 1)
df = clean_string(df, "product_name")
df = clean_string(df, "category")
df = clean_string(df, "segment")
df = clean_string(df, "size", ["S", "M", "L", "XL"])
df = clean_string(df, "color")
df = clean_double(df, "price", 0)
df = clean_double(df, "cogs", 0)
df = df.withColumn(
    "price_cogs_invalid_flag",
    when((col("price").isNotNull()) & (col("cogs").isNotNull()) & (col("cogs") >= col("price")), lit(1)).otherwise(lit(0))
)
write_silver(add_audit(df), "products")

# CUSTOMERS
df = read_raw("customers")
df = clean_int(df, "customer_id", 1)
df = clean_int(df, "zip", 1)
df = clean_string(df, "city")
df = clean_date(df, "signup_date")
df = clean_string(df, "gender")
df = clean_string(df, "age_group")
df = clean_string(df, "acquisition_channel")
write_silver(add_audit(df), "customers")

# PROMOTIONS
df = read_raw("promotions")
df = clean_string(df, "promo_id")
df = clean_string(df, "promo_name")
df = clean_string(df, "promo_type", ["percentage", "fixed"])
df = clean_double(df, "discount_value", 0)
df = clean_date(df, "start_date")
df = clean_date(df, "end_date")
df = clean_string(df, "applicable_category")
df = clean_string(df, "promo_channel")
df = clean_int(df, "stackable_flag", 0, 1)
df = clean_double(df, "min_order_value", 0)
df = df.withColumn(
    "promo_date_invalid_flag",
    when((col("start_date").isNotNull()) & (col("end_date").isNotNull()) & (col("start_date") > col("end_date")), lit(1)).otherwise(lit(0))
)
write_silver(add_audit(df), "promotions")

# GEOGRAPHY
df = read_raw("geography")
df = clean_int(df, "zip", 1)
df = clean_string(df, "city")
df = clean_string(df, "region")
df = clean_string(df, "district")
write_silver(add_audit(df), "geography")

# ORDERS
df = read_raw("orders")
df = clean_int(df, "order_id", 1)
df = clean_date(df, "order_date")
df = clean_int(df, "customer_id", 1)
df = clean_int(df, "zip", 1)
df = clean_string(df, "order_status")
df = clean_string(df, "payment_method")
df = clean_string(df, "device_type")
df = clean_string(df, "order_source")
write_silver(add_audit(df), "orders")

# ORDER_ITEMS
df = read_raw("order_items")
df = clean_int(df, "order_id", 1)
df = clean_int(df, "product_id", 1)
df = clean_int(df, "quantity", 1)
df = clean_double(df, "unit_price", 0)
df = clean_double(df, "discount_amount", 0)
df = clean_string(df, "promo_id")
df = clean_string(df, "promo_id_2")
write_silver(add_audit(df), "order_items")

# PAYMENTS
df = read_raw("payments")
df = clean_int(df, "order_id", 1)
df = clean_string(df, "payment_method")
df = clean_double(df, "payment_value", 0)
df = clean_int(df, "installments", 1)
write_silver(add_audit(df), "payments")

# SHIPMENTS
df = read_raw("shipments")
df = clean_int(df, "order_id", 1)
df = clean_date(df, "ship_date")
df = clean_date(df, "delivery_date")
df = clean_double(df, "shipping_fee", 0)
df = df.withColumn(
    "delivery_days",
    when((col("ship_date").isNotNull()) & (col("delivery_date").isNotNull()), datediff(col("delivery_date"), col("ship_date"))).otherwise(lit(None))
)
df = df.withColumn(
    "delivery_time_invalid_flag",
    when((col("delivery_days").isNotNull()) & (col("delivery_days") < 0), lit(1)).otherwise(lit(0))
)
df = df.withColumn(
    "delivery_time_outlier_flag",
    when((col("delivery_days").isNotNull()) & (col("delivery_days") > 30), lit(1)).otherwise(lit(0))
)
write_silver(add_audit(df), "shipments")

# RETURNS
df = read_raw("returns")
df = clean_string(df, "return_id")
df = clean_int(df, "order_id", 1)
df = clean_int(df, "product_id", 1)
df = clean_date(df, "return_date")
df = clean_string(df, "return_reason")
df = clean_int(df, "return_quantity", 1)
df = clean_double(df, "refund_amount", 0)
write_silver(add_audit(df), "returns")

# REVIEWS
df = read_raw("reviews")
df = clean_string(df, "review_id")
df = clean_int(df, "order_id", 1)
df = clean_int(df, "product_id", 1)
df = clean_int(df, "customer_id", 1)
df = clean_date(df, "review_date")
df = clean_int(df, "rating", 1, 5)
df = clean_string(df, "review_title")
write_silver(add_audit(df), "reviews")

# SALES
df = read_raw("sales")
df = df.withColumnRenamed("Date", "date")
df = df.withColumnRenamed("Revenue", "revenue")
df = df.withColumnRenamed("COGS", "cogs")
df = clean_date(df, "date")
df = clean_double(df, "revenue", 0)
df = clean_double(df, "cogs", 0)
df = df.withColumn(
    "revenue_cogs_invalid_flag",
    when((col("revenue").isNotNull()) & (col("cogs").isNotNull()) & (col("cogs") > col("revenue")), lit(1)).otherwise(lit(0))
)
write_silver(add_audit(df), "sales")

# SAMPLE_SUBMISSION
df = read_raw("sample_submission")
df = df.withColumnRenamed("Date", "date")
df = df.withColumnRenamed("Revenue", "revenue")
df = df.withColumnRenamed("COGS", "cogs")
df = clean_date(df, "date", max_date="2025-12-31")
df = clean_double(df, "revenue", 0)
df = clean_double(df, "cogs", 0)
write_silver(add_audit(df), "sample_submission")

# INVENTORY
df = read_raw("inventory")
df = clean_date(df, "snapshot_date")
df = clean_int(df, "product_id", 1)
df = clean_int(df, "stock_on_hand", 0)
df = clean_int(df, "units_received", 0)
df = clean_int(df, "units_sold", 0)
df = clean_int(df, "stockout_days", 0, 31)
df = clean_double(df, "days_of_supply", 0)
df = clean_double(df, "fill_rate", 0, 1)
df = clean_int(df, "stockout_flag", 0, 1)
df = clean_int(df, "overstock_flag", 0, 1)
df = clean_int(df, "reorder_flag", 0, 1)
df = clean_double(df, "sell_through_rate", 0, 1)
df = clean_string(df, "product_name")
df = clean_string(df, "category")
df = clean_string(df, "segment")
df = clean_int(df, "year", 2012, 2024)
df = clean_int(df, "month", 1, 12)
df = df.withColumn(
    "inventory_month_mismatch_flag",
    when(
        (col("snapshot_date").isNotNull()) &
        (col("year").isNotNull()) &
        (col("month").isNotNull()) &
        ((col("year") != year(col("snapshot_date"))) | (col("month") != month(col("snapshot_date")))),
        lit(1)
    ).otherwise(lit(0))
)
write_silver(add_audit(df), "inventory")

# WEB_TRAFFIC
df = read_raw("web_traffic")
df = clean_date(df, "date")
df = clean_int(df, "sessions", 0)
df = clean_int(df, "unique_visitors", 0)
df = clean_int(df, "page_views", 0)
df = clean_double(df, "bounce_rate", 0, 1)
df = clean_double(df, "avg_session_duration_sec", 0)
df = clean_string(df, "traffic_source")
df = df.withColumn(
    "traffic_volume_invalid_flag",
    when((col("unique_visitors").isNotNull()) & (col("sessions").isNotNull()) & (col("unique_visitors") > col("sessions")), lit(1)).otherwise(lit(0))
)
df = df.withColumn(
    "page_views_invalid_flag",
    when((col("page_views").isNotNull()) & (col("sessions").isNotNull()) & (col("page_views") < col("sessions")), lit(1)).otherwise(lit(0))
)
write_silver(add_audit(df), "web_traffic")

print("DONE: full raw to silver clean without partition.")
spark.stop()
