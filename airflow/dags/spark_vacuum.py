import argparse
from pyspark.sql import SparkSession
from delta.tables import DeltaTable

parser = argparse.ArgumentParser()
parser.add_argument("--s3_path", required=True)
parser.add_argument("--retention_hours", type=float, required=True)
args = parser.parse_args()

spark = (
    SparkSession.builder
    .appName(f"vacuum_{args.s3_path}")
    .config(
        "spark.jars",
        ",".join([
            "/opt/spark/jars/delta-spark_2.12-3.1.0.jar",
            "/opt/spark/jars/delta-storage-3.1.0.jar",
            "/opt/spark/jars/antlr4-runtime-4.9.3.jar",
            "/opt/spark/jars/postgresql-42.7.3.jar",
            "/opt/spark/jars/hadoop-aws-3.3.4.jar",
            "/opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar",
        ])
    )
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "matrix")
    .config("spark.hadoop.fs.s3a.secret.key", "matrix123")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.databricks.delta.retentionDurationCheck.enabled", "false") # Test üçün 168 saatdan aza icazə verir
    .getOrCreate()
)

delta_table = DeltaTable.forPath(spark, args.s3_path)
delta_table.vacuum(args.retention_hours)

spark.stop()