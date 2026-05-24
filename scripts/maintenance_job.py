#!/usr/bin/env python3
"""Scheduled maintenance job for the Iceberg lakehouse.

Run via: python scripts/maintenance_job.py [--compact] [--expire] [--rewrite-manifests] [--orphans]
"""
import argparse
import sys
sys.path.insert(0, "src")
from lakehouse.catalog import get_spark_session
from lakehouse.config import LakehouseConfig
from lakehouse.maintenance import (
    compact_data_files,
    expire_snapshots,
    rewrite_manifests,
    remove_orphan_files,
)

TABLES = [
    "manufacturing.sensor_readings",
    "manufacturing.sensor_alerts",
]

def main() -> None:
    parser = argparse.ArgumentParser(description="Iceberg table maintenance")
    parser.add_argument("--compact", action="store_true", help="Run compaction")
    parser.add_argument("--expire", action="store_true", help="Expire old snapshots")
    parser.add_argument("--rewrite-manifests", action="store_true", help="Rewrite manifests")
    parser.add_argument("--orphans", action="store_true", help="Clean orphan files")
    parser.add_argument("--all", action="store_true", help="Run all maintenance tasks")
    parser.add_argument("--table", type=str, help="Specific table (default: all)")
    args = parser.parse_args()

    if not any([args.compact, args.expire, args.rewrite_manifests, args.orphans, args.all]):
        args.all = True

    config = LakehouseConfig()
    spark = get_spark_session(config, "MaintenanceJob")
    tables = [args.table] if args.table else TABLES

    for table in tables:
        print(f"\n=== Maintenance: {table} ===")
        if args.compact or args.all:
            compact_data_files(spark, table)
        if args.expire or args.all:
            expire_snapshots(spark, table, older_than_days=7, retain_last=5)
        if args.rewrite_manifests or args.all:
            rewrite_manifests(spark, table)
        if args.orphans or args.all:
            remove_orphan_files(spark, table, dry_run=False)

    spark.stop()
    print("\n=== Maintenance Complete ===")

if __name__ == "__main__":
    main()
