"""Catalog management for the Iceberg Lakehouse."""
from __future__ import annotations
import structlog
from pyspark.sql import SparkSession
from lakehouse.config import LakehouseConfig

logger = structlog.get_logger()

ICEBERG_PACKAGES = [
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2",
    "org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1",
    "software.amazon.awssdk:bundle:2.24.8",
    "software.amazon.awssdk:url-connection-client:2.24.8",
]

def get_spark_session(config: LakehouseConfig | None = None, app_name: str | None = None) -> SparkSession:
    """Create a configured SparkSession with Iceberg and Nessie support."""
    if config is None:
        config = LakehouseConfig()
    name = app_name or config.spark.app_name
    session_config = config.spark_session_config()
    builder = SparkSession.builder.appName(name).config("spark.jars.packages", ",".join(ICEBERG_PACKAGES))
    for key, value in session_config.items():
        builder = builder.config(key, str(value))
    spark = builder.getOrCreate()
    logger.info("spark_session_created", app_name=name, catalog=config.catalog_name)
    return spark

def create_namespace(spark: SparkSession, namespace: str) -> None:
    """Create a namespace if it does not exist."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    logger.info("namespace_created", namespace=namespace)

def list_namespaces(spark: SparkSession) -> list[str]:
    """List all namespaces in the current catalog."""
    rows = spark.sql("SHOW NAMESPACES").collect()
    return [row[0] for row in rows]

def list_tables(spark: SparkSession, namespace: str) -> list[str]:
    """List all tables in a namespace."""
    rows = spark.sql(f"SHOW TABLES IN {namespace}").collect()
    return [row[1] for row in rows]

def drop_table(spark: SparkSession, table: str, purge: bool = False) -> None:
    """Drop an Iceberg table."""
    purge_clause = "PURGE" if purge else ""
    spark.sql(f"DROP TABLE IF EXISTS {table} {purge_clause}")
    logger.info("table_dropped", table=table, purge=purge)
