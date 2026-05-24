#!/usr/bin/env python3
"""Create the initial Iceberg tables for the IoT lakehouse."""
import sys
sys.path.insert(0, "src")
from lakehouse.catalog import get_spark_session, create_namespace
from lakehouse.config import LakehouseConfig

def main() -> None:
    print("=== Creating Tables ===")
    config = LakehouseConfig()
    spark = get_spark_session(config, "CreateTables")

    create_namespace(spark, "manufacturing")

    # Main sensor readings table
    spark.sql("""
        CREATE TABLE IF NOT EXISTS manufacturing.sensor_readings (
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
            'format-version' = '2',
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'zstd',
            'write.metadata.delete-after-commit.enabled' = 'true'
        )
    """)
    print("  Created manufacturing.sensor_readings")

    # Alerts table (for row-level delete demos)
    spark.sql("""
        CREATE TABLE IF NOT EXISTS manufacturing.sensor_alerts (
            alert_id    STRING,
            sensor_id   STRING,
            timestamp   TIMESTAMP,
            severity    STRING,
            message     STRING,
            resolved    BOOLEAN
        )
        USING iceberg
        PARTITIONED BY (days(timestamp))
        TBLPROPERTIES ('format-version' = '2')
    """)
    print("  Created manufacturing.sensor_alerts")

    spark.stop()
    print("=== Tables Created ===")

if __name__ == "__main__":
    main()
