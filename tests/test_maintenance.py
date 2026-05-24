"""Tests for maintenance operations."""
import pytest
from unittest.mock import MagicMock, patch
from datetime import datetime

import sys
sys.path.insert(0, "src")
from lakehouse.maintenance import (
    compact_data_files,
    expire_snapshots,
    rewrite_manifests,
    remove_orphan_files,
)

@pytest.mark.unit
class TestMaintenance:
    def test_compact_data_files(self, mock_spark):
        mock_spark.sql.return_value.collect.return_value = [(10, 3)]
        result = compact_data_files(mock_spark, "test.table", target_file_size_mb=256)
        assert result["rewritten_files"] == 10
        assert result["added_files"] == 3
        sql = mock_spark.sql.call_args[0][0]
        assert "rewrite_data_files" in sql

    def test_compact_with_sort_strategy(self, mock_spark):
        mock_spark.sql.return_value.collect.return_value = [(5, 2)]
        result = compact_data_files(mock_spark, "test.table", strategy="sort")
        sql = mock_spark.sql.call_args[0][0]
        assert "sort" in sql

    def test_expire_snapshots(self, mock_spark):
        mock_spark.sql.return_value.collect.return_value = [(3, 2)]
        result = expire_snapshots(mock_spark, "test.table", older_than_days=7)
        assert result["deleted_data_files"] == 3
        sql = mock_spark.sql.call_args[0][0]
        assert "expire_snapshots" in sql

    def test_rewrite_manifests(self, mock_spark):
        mock_spark.sql.return_value.collect.return_value = [(4, 2)]
        result = rewrite_manifests(mock_spark, "test.table")
        assert result["rewritten"] == 4
        sql = mock_spark.sql.call_args[0][0]
        assert "rewrite_manifests" in sql

    def test_remove_orphan_files_dry_run(self, mock_spark):
        mock_spark.sql.return_value.collect.return_value = [("/path/file1.parquet",), ("/path/file2.parquet",)]
        result = remove_orphan_files(mock_spark, "test.table", dry_run=True)
        assert len(result) == 2
        sql = mock_spark.sql.call_args[0][0]
        assert "dry_run => true" in sql
