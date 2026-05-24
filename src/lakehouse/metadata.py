"""Metadata query demonstrations.

Demonstrates querying: history, snapshots, manifests, files,
partitions, and refs metadata tables.
"""
from __future__ import annotations
import structlog
from pyspark.sql import SparkSession, DataFrame
from lakehouse.catalog import get_spark_session
from lakehouse.config import LakehouseConfig

logger = structlog.get_logger()
TABLE = "manufacturing.sensor_readings"

def query_history(spark: SparkSession, table: str) -> DataFrame:
    """Query table history showing all commits."""
    return spark.sql(f"""
        SELECT made_current_at, snapshot_id, parent_id, is_current_ancestor
        FROM {table}.history
        ORDER BY made_current_at DESC
    """)

def query_snapshots(spark: SparkSession, table: str) -> DataFrame:
    """Query detailed snapshot metadata."""
    return spark.sql(f"""
        SELECT snapshot_id, committed_at, operation,
               summary['spark.app.id'] as app_id,
               summary['added-records'] as added_records,
               summary['total-records'] as total_records,
               summary['added-data-files'] as added_files,
               summary['total-data-files'] as total_files
        FROM {table}.snapshots
        ORDER BY committed_at DESC
    """)

def query_manifests(spark: SparkSession, table: str) -> DataFrame:
    """Query manifest file metadata."""
    return spark.sql(f"""
        SELECT path, length, partition_spec_id,
               added_snapshot_id, added_data_files_count,
               existing_data_files_count, deleted_data_files_count
        FROM {table}.manifests
    """)

def query_data_files(spark: SparkSession, table: str) -> DataFrame:
    """Query individual data file metadata."""
    return spark.sql(f"""
        SELECT file_path, file_format, record_count,
               file_size_in_bytes,
               column_sizes, value_counts, null_value_counts,
               lower_bounds, upper_bounds
        FROM {table}.files
        LIMIT 20
    """)

def query_partitions(spark: SparkSession, table: str) -> DataFrame:
    """Query partition statistics."""
    return spark.sql(f"""
        SELECT partition, record_count, file_count, spec_id
        FROM {table}.partitions
    """)

def query_all_data_files(spark: SparkSession, table: str) -> DataFrame:
    """Query all data files across all snapshots."""
    return spark.sql(f"""
        SELECT file_path, file_format, record_count, file_size_in_bytes
        FROM {table}.all_data_files
    """)

def query_refs(spark: SparkSession, table: str) -> DataFrame:
    """Query table references (branches and tags)."""
    return spark.sql(f"""
        SELECT name, type, snapshot_id, max_reference_age_in_ms
        FROM {table}.refs
    """)

def table_summary(spark: SparkSession, table: str) -> dict:
    """Generate a comprehensive table summary."""
    snapshots = query_snapshots(spark, table).collect()
    files = spark.sql(f"SELECT COUNT(*) as cnt, SUM(file_size_in_bytes) as size FROM {table}.files").collect()
    partitions = query_partitions(spark, table).collect()

    summary = {
        "table": table,
        "total_snapshots": len(snapshots),
        "total_files": files[0]["cnt"] if files else 0,
        "total_size_bytes": files[0]["size"] if files else 0,
        "total_partitions": len(partitions),
        "latest_snapshot": snapshots[0]["snapshot_id"] if snapshots else None,
        "latest_operation": snapshots[0]["operation"] if snapshots else None,
    }
    logger.info("table_summary", **summary)
    return summary

def demonstrate_metadata(spark: SparkSession | None = None) -> None:
    """Run the complete metadata query demonstration."""
    if spark is None:
        spark = get_spark_session(LakehouseConfig(), "MetadataQueries")

    logger.info("=== Metadata Queries Demo ===")

    print("\n--- History ---")
    query_history(spark, TABLE).show(truncate=False)

    print("\n--- Snapshots ---")
    query_snapshots(spark, TABLE).show(truncate=False)

    print("\n--- Manifests ---")
    query_manifests(spark, TABLE).show(truncate=False)

    print("\n--- Data Files ---")
    query_data_files(spark, TABLE).show(truncate=False)

    print("\n--- Partitions ---")
    query_partitions(spark, TABLE).show(truncate=False)

    print("\n--- References (branches/tags) ---")
    query_refs(spark, TABLE).show(truncate=False)

    # Summary
    table_summary(spark, TABLE)
    logger.info("=== Metadata Queries Complete ===")

if __name__ == "__main__":
    demonstrate_metadata()
