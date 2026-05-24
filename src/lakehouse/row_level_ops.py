"""Row-level operations: Merge-on-Read and Copy-on-Write modes.

Demonstrates MERGE INTO, UPDATE, DELETE with both write modes,
and performance characteristics of each approach.
"""
from __future__ import annotations
import structlog
from pyspark.sql import SparkSession
from lakehouse.catalog import get_spark_session, create_namespace
from lakehouse.config import LakehouseConfig
from lakehouse.generators.sensor_data import generate_sensor_batch

logger = structlog.get_logger()

def create_cow_table(spark: SparkSession) -> None:
    """Create a Copy-on-Write table (default, best for read-heavy workloads)."""
    spark.sql("""
        CREATE TABLE IF NOT EXISTS manufacturing.sensor_cow (
            sensor_id STRING, timestamp TIMESTAMP,
            temperature DOUBLE, pressure DOUBLE, line_id INT
        ) USING iceberg
        PARTITIONED BY (days(timestamp))
        TBLPROPERTIES (
            'write.delete.mode' = 'copy-on-write',
            'write.update.mode' = 'copy-on-write',
            'write.merge.mode' = 'copy-on-write',
            'format-version' = '2'
        )
    """)
    logger.info("cow_table_created")

def create_mor_table(spark: SparkSession) -> None:
    """Create a Merge-on-Read table (best for write-heavy workloads)."""
    spark.sql("""
        CREATE TABLE IF NOT EXISTS manufacturing.sensor_mor (
            sensor_id STRING, timestamp TIMESTAMP,
            temperature DOUBLE, pressure DOUBLE, line_id INT
        ) USING iceberg
        PARTITIONED BY (days(timestamp))
        TBLPROPERTIES (
            'write.delete.mode' = 'merge-on-read',
            'write.update.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read',
            'format-version' = '2'
        )
    """)
    logger.info("mor_table_created")

def demonstrate_merge_into(spark: SparkSession, table: str) -> None:
    """Demonstrate MERGE INTO (upsert) operation."""
    spark.sql(f"""
        MERGE INTO {table} target
        USING (
            SELECT 'sensor-UPDATE-001' as sensor_id,
                   current_timestamp() as timestamp,
                   42.5 as temperature,
                   101.3 as pressure,
                   1 as line_id
        ) source
        ON target.sensor_id = source.sensor_id
        WHEN MATCHED THEN UPDATE SET
            target.temperature = source.temperature,
            target.pressure = source.pressure
        WHEN NOT MATCHED THEN INSERT *
    """)
    logger.info("merge_into_complete", table=table)

def demonstrate_update(spark: SparkSession, table: str) -> None:
    """Demonstrate row-level UPDATE."""
    spark.sql(f"""
        UPDATE {table}
        SET temperature = temperature * 1.05
        WHERE line_id = 1 AND temperature > 80
    """)
    logger.info("update_complete", table=table)

def demonstrate_delete(spark: SparkSession, table: str) -> None:
    """Demonstrate row-level DELETE (GDPR compliance, data correction)."""
    spark.sql(f"""
        DELETE FROM {table}
        WHERE temperature > 200
    """)
    logger.info("delete_complete", table=table, reason="anomaly_cleanup")

def demonstrate_row_level_ops(spark: SparkSession | None = None) -> None:
    """Run the complete row-level operations demo."""
    if spark is None:
        spark = get_spark_session(LakehouseConfig(), "RowLevelOps")
    create_namespace(spark, "manufacturing")

    # Create both table types
    create_cow_table(spark)
    create_mor_table(spark)

    # Insert data into both
    df = generate_sensor_batch(spark, num_records=500)
    base_cols = ["sensor_id", "timestamp", "temperature", "pressure", "line_id"]
    df_subset = df.select(*base_cols)
    df_subset.writeTo("manufacturing.sensor_cow").append()
    df_subset.writeTo("manufacturing.sensor_mor").append()

    # Demonstrate operations on both
    for table in ["manufacturing.sensor_cow", "manufacturing.sensor_mor"]:
        logger.info(f"--- Operations on {table} ---")
        demonstrate_merge_into(spark, table)
        demonstrate_update(spark, table)
        demonstrate_delete(spark, table)

    logger.info("row_level_ops_complete")

if __name__ == "__main__":
    demonstrate_row_level_ops()
