"""Table maintenance operations for Iceberg tables.

Demonstrates: compaction, snapshot expiry, manifest rewriting,
orphan file cleanup, and sort order optimization.
"""
from __future__ import annotations
import structlog
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from lakehouse.catalog import get_spark_session
from lakehouse.config import LakehouseConfig

logger = structlog.get_logger()

def compact_data_files(
    spark: SparkSession,
    table: str,
    target_file_size_mb: int = 256,
    min_input_files: int = 5,
    strategy: str = "binpack",
) -> dict:
    """Rewrite small files into optimally-sized files.

    Args:
        spark: Active SparkSession.
        table: Fully qualified table name.
        target_file_size_mb: Target file size in MB.
        min_input_files: Minimum number of files to trigger compaction.
        strategy: Compaction strategy (binpack or sort).

    Returns:
        dict with compaction results.
    """
    target_bytes = target_file_size_mb * 1024 * 1024
    result = spark.sql(f"""
        CALL nessie.system.rewrite_data_files(
            table => '{table}',
            strategy => '{strategy}',
            options => map(
                'target-file-size-bytes', '{target_bytes}',
                'min-input-files', '{min_input_files}',
                'max-concurrent-file-group-rewrites', '5'
            )
        )
    """).collect()
    stats = {
        "rewritten_files": result[0][0] if result else 0,
        "added_files": result[0][1] if result else 0,
    }
    logger.info("compaction_complete", table=table, strategy=strategy, **stats)
    return stats

def compact_with_sort(spark: SparkSession, table: str, sort_columns: list[str]) -> dict:
    """Compact files with sort-order optimization for query performance."""
    sort_expr = ", ".join(sort_columns)
    result = spark.sql(f"""
        CALL nessie.system.rewrite_data_files(
            table => '{table}',
            strategy => 'sort',
            sort_order => '{sort_expr}',
            options => map('target-file-size-bytes', '268435456')
        )
    """).collect()
    stats = {"rewritten": result[0][0] if result else 0, "added": result[0][1] if result else 0}
    logger.info("sort_compaction_complete", table=table, sort_columns=sort_columns, **stats)
    return stats

def expire_snapshots(
    spark: SparkSession,
    table: str,
    older_than_days: int = 7,
    retain_last: int = 5,
) -> dict:
    """Expire old snapshots and remove associated data files.

    Args:
        table: Fully qualified table name.
        older_than_days: Expire snapshots older than N days.
        retain_last: Always retain at least N snapshots.
    """
    cutoff = (datetime.utcnow() - timedelta(days=older_than_days)).strftime("%Y-%m-%d %H:%M:%S")
    result = spark.sql(f"""
        CALL nessie.system.expire_snapshots(
            table => '{table}',
            older_than => TIMESTAMP '{cutoff}',
            retain_last => {retain_last},
            stream_results => true
        )
    """).collect()
    stats = {
        "deleted_data_files": result[0][0] if result else 0,
        "deleted_manifest_files": result[0][1] if result else 0,
    }
    logger.info("snapshots_expired", table=table, older_than=cutoff, **stats)
    return stats

def rewrite_manifests(spark: SparkSession, table: str) -> dict:
    """Rewrite manifest files for faster query planning."""
    result = spark.sql(f"""
        CALL nessie.system.rewrite_manifests(table => '{table}')
    """).collect()
    stats = {
        "rewritten": result[0][0] if result else 0,
        "added": result[0][1] if result else 0,
    }
    logger.info("manifests_rewritten", table=table, **stats)
    return stats

def remove_orphan_files(
    spark: SparkSession,
    table: str,
    older_than_days: int = 3,
    dry_run: bool = True,
) -> list[str]:
    """Find and optionally remove orphan files not referenced by metadata.

    Args:
        table: Fully qualified table name.
        older_than_days: Only consider files older than N days.
        dry_run: If True, only list files without deleting.
    """
    cutoff = (datetime.utcnow() - timedelta(days=older_than_days)).strftime("%Y-%m-%d %H:%M:%S")
    result = spark.sql(f"""
        CALL nessie.system.remove_orphan_files(
            table => '{table}',
            older_than => TIMESTAMP '{cutoff}',
            dry_run => {str(dry_run).lower()}
        )
    """).collect()
    orphan_files = [row[0] for row in result]
    logger.info("orphan_scan_complete", table=table, found=len(orphan_files), dry_run=dry_run)
    return orphan_files

def demonstrate_maintenance(spark: SparkSession | None = None) -> None:
    """Run the complete maintenance demonstration."""
    if spark is None:
        spark = get_spark_session(LakehouseConfig(), "Maintenance")
    table = "manufacturing.sensor_readings"

    logger.info("=== Table Maintenance Demo ===")

    # Show current file statistics
    files_df = spark.sql(f"SELECT * FROM {table}.files")
    logger.info("current_files", count=files_df.count())

    # Compaction
    compact_data_files(spark, table, target_file_size_mb=128)

    # Expire old snapshots
    expire_snapshots(spark, table, older_than_days=1, retain_last=3)

    # Rewrite manifests
    rewrite_manifests(spark, table)

    # Orphan file scan (dry run)
    orphans = remove_orphan_files(spark, table, dry_run=True)
    if orphans:
        logger.info("orphan_files_found", count=len(orphans), files=orphans[:5])

    logger.info("=== Maintenance Complete ===")

if __name__ == "__main__":
    demonstrate_maintenance()
