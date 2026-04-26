DATATHON DATA ENGINEERING PIPELINE
=================================

1. OVERVIEW
-----------

This project implements an end-to-end Data Engineering pipeline from raw data to analytics-ready datasets.

Pipeline flow:

PostgreSQL (Raw)
→ Spark Ingestion
→ HDFS Bronze (Raw)
→ Spark Cleaning
→ HDFS Silver (Cleaned)
→ Spark Transformation
→ HDFS Gold (Star Schema)
→ CSV Export
→ Superset Dashboard


2. ARCHITECTURE
---------------

CSV Data
   ↓
PostgreSQL (Raw Layer)
   ↓
Spark Ingestion
   ↓
HDFS Bronze (Raw Data)
   ↓
Spark Cleaning
   ↓
HDFS Silver (Clean Data)
   ↓
Spark Transformation
   ↓
HDFS Gold (Dim + Fact Tables)
   ↓
CSV Export
   ↓
Superset Dashboard


3. DATASET DESCRIPTION
----------------------

The dataset simulates an e-commerce system.

Core tables:
- orders
- order_items
- customers
- products
- payments
- shipments
- returns
- reviews

Analytical tables:
- sales
- inventory
- web_traffic
- promotions
- geography


4. TECHNOLOGY STACK
-------------------

- Storage: HDFS
- Processing: Apache Spark (PySpark)
- Database: PostgreSQL
- Orchestration: Airflow
- Visualization: Apache Superset
- Language: Python


5. DATA LAYERS
--------------

5.1 Bronze Layer (Raw)
----------------------
- Data ingested from PostgreSQL
- Stored in HDFS (Parquet)
- No transformation


5.2 Silver Layer (Cleaned)
--------------------------

Data quality handling:

Missing values:
→ NULL + _null_flag

Invalid values:
→ String → "UNKNOWN"
→ Numeric/Date → NULL
→ _invalid_flag

Outliers:
→ NULL + _outlier_flag

Business rules:
- price < cogs
- start_date > end_date
- delivery_days < 0
- visitors > sessions


5.3 Gold Layer (Star Schema)
----------------------------

Dimension tables:
- dim_product
- dim_customer
- dim_promotion
- dim_geography
- dim_date

Fact tables:
- fact_order_items
- fact_payments
- fact_shipments
- fact_returns
- fact_reviews
- fact_sales_daily
- fact_inventory_monthly
- fact_web_traffic_daily


6. SCD TYPE 2
-------------

Applied to:
- dim_product
- dim_customer
- dim_promotion

Columns:
- effective_from
- effective_to
- is_current


7. HOW TO RUN
-------------

Step 1: Start PostgreSQL

sudo service postgresql start


Step 2: Ingest data to Bronze

spark-submit ingest_postgres_to_hdfs_bronze.py


Step 3: Clean data to Silver

spark-submit defined_data.py


Step 4: Build Gold (Star Schema)

spark-submit build_silver_to_gold.py


Step 5: Export CSV

spark-submit export_gold_to_csv.py


Step 6: Copy to Windows

cp -r /home/dloc/datathon/export_csv /mnt/c/Users/<USERS>/Desktop/


8. SUPERSET DASHBOARD
---------------------

Main dashboards:

- Revenue Trend
- Product Performance
- Return Analysis
- Web Traffic Analysis
- Inventory Health


9. CHALLENGES & SOLUTIONS
--------------------------

Small files problem:
Cause: partition by day
Solution: remove day partition

Duplicate columns:
Cause: selecting columns multiple times
Solution: filter columns

JDBC error:
Cause: missing driver
Solution: add PostgreSQL jar

HDFS path error:
Cause: skipping steps
Solution: run pipeline in order


10. KEY LEARNINGS
----------------

- Medallion Architecture (Bronze → Silver → Gold)
- Data Quality Processing
- Star Schema Design
- SCD Type 2 Implementation
- Spark Optimization
- Airflow Orchestration


11. FUTURE IMPROVEMENTS
-----------------------

- Incremental processing
- Streaming pipeline (Kafka)
- Data validation (Soda)

