"""Partition evolution demonstrations.

Demonstrates changing partition strategy without rewriting existing data.
Shows hidden partitioning transforms: year, month, day, hour, bucket, truncate.
"""
from __future__ import annotations
import structlog
from pyspark.sql import SparkSession
from lakehouse.catalog import get_spark_session, create_namespace
from lakehouse.config import LakehouseConfig
from lakehouse.generators.sensor_data import generate_sensor_batch

logger = structlog.get_logger()
TABLE = "manufacturing.sensor_partitioned"

def create_table_with_daily_partitions(spark: SparkSession) -> None:
    """Create table with daily partitioning (initial strategy)."""
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TABLE} (
            sensor_id   STRING,
            timestamp   TIMESTAMP,
            temperature DOUBLE,
            pressure    DOUBLE,
            vibration   DOUBLE,
            line_id     INT,
            region      STRING
        )
        USING iceberg
        PARTITIONED BY (days(timestamp))
        TBLPROPERTIES ('format-version' = '2')
    """)
    logger.info("table_created_daily_partition", table=TABLE)

def evolve_to_hourly_partitions(spark: SparkSession) -> None:
    """Evolve from daily to hourly partitioning.

    Existing data stays in daily partitions.
    New data will be written to hourly partitions.
    Queries spanning both work transparently.
    """
    spark.sql(f"ALTER TABLE {TABLE} REPLACE PARTITION FIELD days(timestamp) WITH hours(timestamp)")
    logger.info("partition_evolved", old="days(timestamp)", new="hours(timestamp)")

def add_bucket_partition(spark: SparkSession) -> None:
    """Add bucket partitioning on sensor_id for even distribution."""
    spark.sql(f"ALTER TABLE {TABLE} ADD PARTITION FIELD bucket(16, sensor_id)")
    logger.info("partition_added", field="bucket(16, sensor_id)")

def add_truncate_partition(spark: SparkSession) -> None:
    """Add truncate partitioning on region for prefix-based grouping."""
    spark.sql(f"ALTER TABLE {TABLE} ADD PARTITION FIELD truncate(2, region)")
    logger.info("partition_added", field="truncate(2, region)")

def drop_partition_field(spark: SparkSession) -> None:
    """Drop a partition field without data rewrite."""
    spark.sql(f"ALTER TABLE {TABLE} DROP PARTITION FIELD bucket(16, sensor_id)")
    logger.info("partition_dropped", field="bucket(16, sensor_id)")

def show_partition_spec_history(spark: SparkSession) -> None:
    """Display the partition spec evolution history."""
    spark.sql(f"SELECT * FROM {TABLE}.partitions").show(truncate=False)

def demonstrate_hidden_partitioning(spark: SparkSession) -> None:
    """Show all hidden partitioning transforms."""
    logger.info("=== Hidden Partitioning Transforms ===")
    transforms = {
        "manufacturing.demo_year": "PARTITIONED BY (years(timestamp))",
        "manufacturing.demo_month": "PARTITIONED BY (months(timestamp))",
        "manufacturing.demo_day": "PARTITIONED BY (days(timestamp))",
        "manufacturing.demo_hour": "PARTITIONED BY (hours(timestamp))",
        "manufacturing.demo_bucket": "PARTITIONED BY (bucket(8, sensor_id))",
        "manufacturing.demo_truncate": "PARTITIONED BY (truncate(4, sensor_id))",
    }
    for table_name, partition_clause in transforms.items():
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
                sensor_id STRING, timestamp TIMESTAMP, value DOUBLE
            ) USING iceberg {partition_clause}
        """)
        logger.info("hidden_partition_demo", table=table_name, transform=partition_clause)

def demonstrate_partition_evolution(spark: SparkSession | None = None) -> None:
    """Run the complete partition evolution demonstration."""
    if spark is None:
        spark = get_spark_session(LakehouseConfig(), "PartitionEvolution")
    create_namespace(spark, "manufacturing")

    # Phase 1: Daily partitions
    create_table_with_daily_partitions(spark)
    df1 = generate_sensor_batch(spark, num_records=2000)
    df1.withColumn("region", df1.sensor_id.substr(1, 2)).writeTo(TABLE).append()
    logger.info("daily_data_written", records=2000)

    # Phase 2: Evolve to hourly
    evolve_to_hourly_partitions(spark)
    df2 = generate_sensor_batch(spark, num_records=1000)
    df2.withColumn("region", df2.sensor_id.substr(1, 2)).writeTo(TABLE).append()
    logger.info("hourly_data_written", records=1000)

    # Phase 3: Add bucket partition
    add_bucket_partition(spark)
    add_truncate_partition(spark)

    # Show partition evolution
    show_partition_spec_history(spark)
    demonstrate_hidden_partitioning(spark)
    logger.info("partition_evolution_complete")

if __name__ == "__main__":
    demonstrate_partition_evolution()
