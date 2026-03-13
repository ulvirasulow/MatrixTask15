from airflow import DAG
from airflow.models import Variable
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.decorators import task
from datetime import datetime

# Bütün lazımi JAR fayllarının yollarını əvvəlcədən təyin edirik
JARS = ",".join([
    "/opt/spark/jars/delta-spark_2.12-3.1.0.jar",
    "/opt/spark/jars/delta-storage-3.1.0.jar",
    "/opt/spark/jars/antlr4-runtime-4.9.3.jar",
    "/opt/spark/jars/postgresql-42.7.3.jar",
    "/opt/spark/jars/hadoop-aws-3.3.4.jar",
    "/opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar",
])

with DAG(
    dag_id="master_etl_and_vacuum_dag",
    start_date=datetime(2023, 1, 1),
    schedule_interval=None,
    catchup=False
) as dag:

    @task
    def get_ingest_configs():
        return Variable.get("ingest_configs", deserialize_json=True)

    @task
    def get_vacuum_configs():
        return Variable.get("vacuum_configs", deserialize_json=True)

    @task
    def format_ingest_args(config, **kwargs):
        ds = kwargs['ds'] 
        return [
            "--postgres_table", config["postgres_table"],
            "--s3_path", config["s3_path"],
            "--etl_date", ds
        ]

    @task
    def format_vacuum_args(config):
        return [
            "--s3_path", config["s3_path"],
            "--retention_hours", str(config["retention_hours"])
        ]

    ingest_configs = get_ingest_configs()
    ingest_args_list = format_ingest_args.expand(config=ingest_configs)

    vacuum_configs = get_vacuum_configs()
    vacuum_args_list = format_vacuum_args.expand(config=vacuum_configs)

    # Ingest Taskı - JARS parametri əlavə olundu
    ingest_task = SparkSubmitOperator.partial(
        task_id="run_ingest_job",
        application="/opt/airflow/dags/spark_ingest.py",
        conn_id="spark_default",
        jars=JARS  # <--- Dəyişiklik buradadır
    ).expand(application_args=ingest_args_list)

    # Vacuum Taskı - JARS parametri əlavə olundu
    vacuum_task = SparkSubmitOperator.partial(
        task_id="run_vacuum_job",
        application="/opt/airflow/dags/spark_vacuum.py",
        conn_id="spark_default",
        jars=JARS  # <--- Dəyişiklik buradadır
    ).expand(application_args=vacuum_args_list)

    ingest_task >> vacuum_task