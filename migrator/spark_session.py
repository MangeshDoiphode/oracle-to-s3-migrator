"""Build a SparkSession wired for Oracle JDBC and S3-compatible storage."""
from __future__ import annotations

from pyspark.sql import SparkSession

from migrator.config import Config

# Packages are fetched from Maven on first run. Versions are pinned for repeatability.
# hadoop-aws must match the Hadoop version bundled with the pinned PySpark (3.5.3 -> 3.3.4).
PACKAGES = ",".join(
    [
        "com.oracle.database.jdbc:ojdbc11:23.5.0.24.07",
        "org.apache.hadoop:hadoop-aws:3.3.4",
        "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    ]
)


# Iceberg's Spark library; it must match Spark 3.5 and Scala 2.12 (the PySpark 3.5.3 build).
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1"


def s3a_settings(cfg: Config) -> dict[str, str]:
    """Hadoop S3A settings for the target: Silo/MinIO locally, or real AWS S3."""
    t = cfg.target
    out = {
        "spark.hadoop.fs.s3a.endpoint": t.endpoint,
        "spark.hadoop.fs.s3a.access.key": t.access_key,
        "spark.hadoop.fs.s3a.secret.key": t.secret_key,
        # Silo/MinIO need path-style URLs (http://host:9000/bucket/key); real S3 uses
        # virtual-hosted URLs (https://bucket.s3.region.amazonaws.com/key).
        "spark.hadoop.fs.s3a.path.style.access": str(t.path_style_access).lower(),
        "spark.hadoop.fs.s3a.connection.ssl.enabled": str(t.endpoint.startswith("https")).lower(),
    }
    if t.region:
        out["spark.hadoop.fs.s3a.endpoint.region"] = t.region
    return out


def build(cfg: Config, app_name: str = "oracle-to-s3-migrator") -> SparkSession:
    t = cfg.target
    packages = PACKAGES + ("," + ICEBERG_PACKAGE if t.iceberg else "")
    builder = (
        SparkSession.builder.appName(app_name)
        .master(cfg.spark.master)
        .config("spark.jars.packages", packages)
        # In local mode Spark runs inside one JVM, so the DRIVER memory is what limits it;
        # executor_memory only matters on a cluster (EMR). Default heap is just 1 GB.
        .config("spark.driver.memory", cfg.spark.driver_memory)
        .config("spark.executor.memory", cfg.spark.executor_memory)
        # Writing with partitionBy normally makes Spark SORT each task's rows by the partition
        # column first. Each task here already holds exactly one slice, so the sort is wasted
        # work and, on 2.5M wide rows per task, ran the JVM out of memory (OutOfMemoryError).
        # These two settings switch to "one open file per partition value" instead of sorting.
        .config("spark.sql.optimizer.plannedWrite.enabled", "false")
        .config("spark.sql.maxConcurrentOutputFileWriters", "8")
        .config("spark.sql.parquet.compression.codec", t.compression)
        # Spark's console progress bars clutter Airflow logs; the migrator logs its own progress.
        .config("spark.ui.showConsoleProgress", "false")
    )
    for key, value in s3a_settings(cfg).items():
        builder = builder.config(key, value)
    if t.iceberg:
        ic = t.iceberg
        # A "catalog" is the registry that knows where each Iceberg table's metadata lives.
        # The Hadoop catalog keeps it as files under the warehouse path in S3/Silo. Fine for
        # one writer (this tool commits once per run); on AWS you would use the Glue catalog.
        builder = (
            builder
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config(f"spark.sql.catalog.{ic.catalog}", "org.apache.iceberg.spark.SparkCatalog")
            .config(f"spark.sql.catalog.{ic.catalog}.type", "hadoop")
            .config(f"spark.sql.catalog.{ic.catalog}.warehouse", ic.warehouse)
        )
    return builder.getOrCreate()
