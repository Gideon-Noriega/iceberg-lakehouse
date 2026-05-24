"""Schema evolution demonstrations for Iceberg tables.

Demonstrates: adding, renaming, dropping, reordering columns,
widening types, and nested struct evolution.
"""
from __future__ import annotations
import structlog
from pyspark.sql import SparkSession
from lakehouse.catalog import get_spark_session, create_namespace
from lakehouse.config import LakehouseConfig
from lakehouse.generators.sensor_data import generate_sensor_batch

logger = structlog.get_logger()
TABLE = "manufacturing.sensor_readings"

def create_initial_table(spark: SparkSession) -> None:
    """Create the initial sensor_readings table with a basic schema."""
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TABLE} (
            sensor_id       STRING      COMMENT 'Unique sensor identifier',
            timestamp       TIMESTAMP   COMMENT 'Reading timestamp (UTC)',
            temperature     DOUBLE      COMMENT 'Temperature in Celsius',
            pressure        DOUBLE      COMMENT 'Pressure in PSI',
            vibration       DOUBLE      COMMENT 'Vibration amplitude (mm/s)',
            line_id         INT         COMMENT 'Production line number',
            status          STRING      COMMENT 'Sensor status'
        )
        USING iceberg
        PARTITIONED BY (days(timestamp), line_id)
        TBLPROPERTIES (
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'zstd',
            'commit.retry.num-retries' = '4'
        )
    """)
    logger.info("table_created", table=TABLE)

def add_columns(spark: SparkSession) -> None:
    """Add humidity and power columns without rewriting data."""
    spark.sql(f"""
        ALTER TABLE {TABLE} ADD COLUMNS (
            humidity    DOUBLE COMMENT 'Relative humidity percentage',
            power_watts DOUBLE COMMENT 'Power consumption in watts'
        )
    """)
    logger.info("columns_added", columns=["humidity", "power_watts"])

def rename_column(spark: SparkSession) -> None:
    """Rename vibration to vibration_amplitude_mms."""
    spark.sql(f"ALTER TABLE {TABLE} RENAME COLUMN vibration TO vibration_amplitude_mms")
    logger.info("column_renamed", old="vibration", new="vibration_amplitude_mms")

def widen_column_type(spark: SparkSession) -> None:
    """Widen line_id from INT to BIGINT."""
    spark.sql(f"ALTER TABLE {TABLE} ALTER COLUMN line_id TYPE BIGINT")
    logger.info("column_widened", column="line_id", new_type="BIGINT")

def add_nested_struct(spark: SparkSession) -> None:
    """Add a nested struct column for sensor metadata."""
    spark.sql(f"""
        ALTER TABLE {TABLE} ADD COLUMNS (
            metadata STRUCT<firmware_version: STRING, calibration_date: DATE, batch_id: STRING>
        )
    """)
    logger.info("nested_struct_added", column="metadata")

def drop_column(spark: SparkSession) -> None:
    """Drop the deprecated status column."""
    spark.sql(f"ALTER TABLE {TABLE} DROP COLUMN status")
    logger.info("column_dropped", column="status")

def demonstrate_schema_evolution(spark: SparkSession | None = None) -> None:
    """Run the complete schema evolution demonstration."""
    if spark is None:
        spark = get_spark_session(LakehouseConfig(), "SchemaEvolution")
    create_namespace(spark, "manufacturing")

    create_initial_table(spark)
    df = generate_sensor_batch(spark, num_records=1000)
    df.writeTo(TABLE).append()
    logger.info("initial_data_written", records=1000)

    add_columns(spark)
    rename_column(spark)
    widen_column_type(spark)
    add_nested_struct(spark)

    df_new = generate_sensor_batch(spark, num_records=500, include_humidity=True)
    df_new.writeTo(TABLE).append()
    logger.info("evolved_data_written", records=500)

    spark.sql(f"SELECT * FROM {TABLE} LIMIT 5").show(truncate=False)
    spark.sql(f"SELECT * FROM {TABLE}.history").show(truncate=False)
    logger.info("schema_evolution_complete")

if __name__ == "__main__":
    demonstrate_schema_evolution()
