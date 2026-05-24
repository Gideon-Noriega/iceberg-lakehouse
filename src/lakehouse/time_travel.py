"""Time travel query demonstrations.

Demonstrates snapshot-based and timestamp-based time travel,
rollback operations, and cherry-picking changes.
"""
from __future__ import annotations
import structlog
from datetime import datetime, timedelta
from pyspark.sql import SparkSession, DataFrame
from lakehouse.catalog import get_spark_session, create_namespace
from lakehouse.config import LakehouseConfig
from lakehouse.generators.sensor_data import generate_sensor_batch

logger = structlog.get_logger()
TABLE = "manufacturing.sensor_readings"

def query_by_snapshot_id(spark: SparkSession, table: str, snapshot_id: int) -> DataFrame:
    """Query a table at a specific snapshot."""
    return spark.read.option("snapshot-id", str(snapshot_id)).table(table)

def query_by_timestamp(spark: SparkSession, table: str, as_of: str) -> DataFrame:
    """Query a table as of a specific timestamp.

    Args:
        spark: Active SparkSession.
        table: Table name.
        as_of: Timestamp string (e.g., '2024-01-15 10:00:00').
    """
    return spark.read.option("as-of-timestamp", as_of).table(table)

def query_snapshot_sql(spark: SparkSession, table: str, snapshot_id: int) -> DataFrame:
    """Query a specific snapshot using SQL syntax."""
    return spark.sql(f"SELECT * FROM {table} VERSION AS OF {snapshot_id}")

def query_timestamp_sql(spark: SparkSession, table: str, timestamp: str) -> DataFrame:
    """Query at a timestamp using SQL syntax."""
    return spark.sql(f"SELECT * FROM {table} TIMESTAMP AS OF '{timestamp}'")

def get_snapshot_history(spark: SparkSession, table: str) -> DataFrame:
    """Get the complete snapshot history of a table."""
    return spark.sql(f"SELECT * FROM {table}.history ORDER BY made_current_at DESC")

def get_snapshots(spark: SparkSession, table: str) -> DataFrame:
    """Get detailed snapshot metadata."""
    return spark.sql(f"SELECT * FROM {table}.snapshots ORDER BY committed_at DESC")

def rollback_to_snapshot(spark: SparkSession, table: str, snapshot_id: int) -> None:
    """Rollback table to a previous snapshot (creates a new snapshot)."""
    spark.sql(f"CALL nessie.system.rollback_to_snapshot('{table}', {snapshot_id})")
    logger.info("rollback_complete", table=table, snapshot_id=snapshot_id)

def rollback_to_timestamp(spark: SparkSession, table: str, timestamp: str) -> None:
    """Rollback table to a specific timestamp."""
    spark.sql(f"CALL nessie.system.rollback_to_timestamp('{table}', TIMESTAMP '{timestamp}')")
    logger.info("rollback_to_timestamp", table=table, timestamp=timestamp)

def incremental_read(spark: SparkSession, table: str, start_snapshot: int, end_snapshot: int) -> DataFrame:
    """Read only the changes between two snapshots (incremental)."""
    return (
        spark.read
        .option("start-snapshot-id", str(start_snapshot))
        .option("end-snapshot-id", str(end_snapshot))
        .table(table)
    )

def demonstrate_time_travel(spark: SparkSession | None = None) -> None:
    """Run the complete time travel demonstration."""
    if spark is None:
        spark = get_spark_session(LakehouseConfig(), "TimeTravel")
    create_namespace(spark, "manufacturing")

    # Write multiple batches to create snapshot history
    snapshots = []
    for i in range(5):
        df = generate_sensor_batch(spark, num_records=200)
        df.writeTo(TABLE).append()
        current = spark.sql(f"SELECT snapshot_id FROM {TABLE}.snapshots ORDER BY committed_at DESC LIMIT 1")
        snap_id = current.collect()[0][0]
        snapshots.append(snap_id)
        logger.info("batch_written", batch=i+1, snapshot_id=snap_id)

    # Query historical snapshots
    logger.info("=== Snapshot-based Time Travel ===")
    historical = query_by_snapshot_id(spark, TABLE, snapshots[0])
    logger.info("snapshot_query", snapshot=snapshots[0], count=historical.count())

    # Query by timestamp
    logger.info("=== Timestamp-based Time Travel ===")
    one_hour_ago = (datetime.utcnow() - timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
    ts_result = query_timestamp_sql(spark, TABLE, one_hour_ago)
    logger.info("timestamp_query", as_of=one_hour_ago, count=ts_result.count())

    # Incremental read
    logger.info("=== Incremental Read ===")
    if len(snapshots) >= 2:
        incremental = incremental_read(spark, TABLE, snapshots[0], snapshots[-1])
        logger.info("incremental_read", from_snap=snapshots[0], to_snap=snapshots[-1], count=incremental.count())

    # Show history
    get_snapshot_history(spark, TABLE).show(truncate=False)
    logger.info("time_travel_complete")

if __name__ == "__main__":
    demonstrate_time_travel()
