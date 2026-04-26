from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

default_args = {
    "owner": "dloc",
    "retries": 1,
}

with DAG(
    dag_id="datathon_bronze_silver_gold_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 4, 1),
    schedule_interval=None,
    catchup=False,
    tags=["datathon", "de", "spark", "hdfs"],
) as dag:

    start_hdfs = BashOperator(
        task_id="check_hdfs",
        bash_command="hdfs dfs -ls /user/datathon || hdfs dfs -mkdir -p /user/datathon"
    )

    ingest_bronze = BashOperator(
        task_id="postgres_to_raw_hdfs",
        bash_command="""
        spark-submit \
          --jars /home/dloc/fintech-data-pipeline/DataLake/jars/postgresql-42.7.3.jar \
          --driver-class-path /home/dloc/fintech-data-pipeline/DataLake/jars/postgresql-42.7.3.jar \
          /home/dloc/datathon/dataLake/ingest_postgres_to_hdfs_bronze.py
        """
    )

    clean_silver = BashOperator(
        task_id="raw_to_silver",
        bash_command="""
        hdfs dfs -rm -r -f /user/datathon/silver;
        hdfs dfs -mkdir -p /user/datathon/silver;
        spark-submit /home/dloc/datathon/dataWarehouse/defined_data.py
        """
    )

    build_gold = BashOperator(
        task_id="silver_to_gold_star_schema",
        bash_command="""
        hdfs dfs -rm -r -f /user/datathon/gold;
        hdfs dfs -mkdir -p /user/datathon/gold;
        spark-submit /home/dloc/datathon/dataWarehouse/build_silver_to_gold.py
        """
    )

    export_csv = BashOperator(
        task_id="export_gold_to_csv",
        bash_command="""
        rm -rf /home/dloc/datathon/export_csv;
        spark-submit /home/dloc/datathon/dataWarehouse/export_gold_to_csv.py
        """
    )

    start_hdfs >> ingest_bronze >> clean_silver >> build_gold >> export_csv

