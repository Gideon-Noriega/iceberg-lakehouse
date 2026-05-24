"""Branching and tagging demonstrations.

Demonstrates: audit branches, WAP (Write-Audit-Publish) pattern,
branch creation, tagging, and cherry-picking between branches.
"""
from __future__ import annotations
import structlog
from pyspark.sql import SparkSession
from lakehouse.catalog import get_spark_session, create_namespace
from lakehouse.config import LakehouseConfig
from lakehouse.generators.sensor_data import generate_sensor_batch

logger = structlog.get_logger()
TABLE = "manufacturing.sensor_readings"

def create_branch(spark: SparkSession, table: str, branch: str, from_ref: str = "main") -> None:
    """Create a new branch from an existing reference."""
    spark.sql(f"ALTER TABLE {table} CREATE BRANCH {branch}")
    logger.info("branch_created", table=table, branch=branch, from_ref=from_ref)

def create_tag(spark: SparkSession, table: str, tag: str, snapshot_id: int | None = None) -> None:
    """Create an immutable tag at the current or specified snapshot."""
    if snapshot_id:
        spark.sql(f"ALTER TABLE {table} CREATE TAG {tag} AS OF VERSION {snapshot_id}")
    else:
        spark.sql(f"ALTER TABLE {table} CREATE TAG {tag}")
    logger.info("tag_created", table=table, tag=tag, snapshot_id=snapshot_id)

def create_tag_with_retention(
    spark: SparkSession, table: str, tag: str, retain_days: int = 365
) -> None:
    """Create a tag with snapshot retention policy."""
    spark.sql(f"""
        ALTER TABLE {table} CREATE TAG {tag}
        RETAIN {retain_days} DAYS
    """)
    logger.info("tag_created_with_retention", table=table, tag=tag, retain_days=retain_days)

def write_to_branch(spark: SparkSession, table: str, branch: str) -> None:
    """Write data to a specific branch."""
    spark.sql(f"SET spark.wap.branch = {branch}")
    df = generate_sensor_batch(spark, num_records=100)
    df.writeTo(table).append()
    logger.info("data_written_to_branch", table=table, branch=branch, records=100)

def query_branch(spark: SparkSession, table: str, branch: str):
    """Query data from a specific branch."""
    return spark.sql(f"SELECT * FROM {table} VERSION AS OF '{branch}'")

def drop_branch(spark: SparkSession, table: str, branch: str) -> None:
    """Drop a branch."""
    spark.sql(f"ALTER TABLE {table} DROP BRANCH {branch}")
    logger.info("branch_dropped", table=table, branch=branch)

def fast_forward_branch(spark: SparkSession, table: str, branch: str, to_ref: str) -> None:
    """Fast-forward a branch to another reference."""
    spark.sql(f"""
        CALL nessie.system.fast_forward(
            table => '{table}',
            branch => '{branch}',
            to => '{to_ref}'
        )
    """)
    logger.info("branch_fast_forwarded", table=table, branch=branch, to=to_ref)

def demonstrate_wap_pattern(spark: SparkSession) -> None:
    """Demonstrate Write-Audit-Publish workflow.

    1. Create audit branch
    2. Write data to audit branch
    3. Validate data quality
    4. Publish (fast-forward main) or reject (drop branch)
    """
    logger.info("=== WAP Pattern Demo ===")

    # Step 1: Create audit branch
    create_branch(spark, TABLE, "etl_audit_20240115")

    # Step 2: Enable WAP mode
    spark.sql(f"""
        ALTER TABLE {TABLE}
        SET TBLPROPERTIES ('write.wap.enabled' = 'true')
    """)

    # Step 3: Write to audit branch
    write_to_branch(spark, TABLE, "etl_audit_20240115")

    # Step 4: Validate (check for anomalies)
    audit_data = query_branch(spark, TABLE, "etl_audit_20240115")
    anomaly_count = audit_data.filter("temperature > 200").count()

    if anomaly_count == 0:
        logger.info("audit_passed", anomalies=0)
        # Publish: fast-forward main to audit branch
        fast_forward_branch(spark, TABLE, "main", "etl_audit_20240115")
        logger.info("data_published")
    else:
        logger.warning("audit_failed", anomalies=anomaly_count)
        drop_branch(spark, TABLE, "etl_audit_20240115")
        logger.info("branch_rejected_and_dropped")

    # Reset WAP
    spark.sql(f"SET spark.wap.branch = main")

def demonstrate_branching(spark: SparkSession | None = None) -> None:
    """Run the complete branching demonstration."""
    if spark is None:
        spark = get_spark_session(LakehouseConfig(), "Branching")
    create_namespace(spark, "manufacturing")

    logger.info("=== Branching & Tagging Demo ===")

    # Create release tags
    snapshots = spark.sql(f"SELECT snapshot_id FROM {TABLE}.snapshots LIMIT 3").collect()
    if snapshots:
        create_tag(spark, TABLE, "v1_release", snapshots[0][0])

    # Create feature branch
    create_branch(spark, TABLE, "feature_new_sensors")
    write_to_branch(spark, TABLE, "feature_new_sensors")

    # WAP pattern
    demonstrate_wap_pattern(spark)

    logger.info("=== Branching Complete ===")

if __name__ == "__main__":
    demonstrate_branching()
