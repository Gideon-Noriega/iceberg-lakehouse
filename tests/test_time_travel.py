"""Tests for time travel operations."""
import pytest
from unittest.mock import MagicMock

import sys
sys.path.insert(0, "src")
from lakehouse.time_travel import (
    query_by_snapshot_id,
    query_by_timestamp,
    query_snapshot_sql,
    query_timestamp_sql,
    get_snapshot_history,
    get_snapshots,
)

@pytest.mark.unit
class TestTimeTravel:
    def test_query_by_snapshot_id(self, mock_spark):
        query_by_snapshot_id(mock_spark, "test.table", 12345)
        mock_spark.read.option.assert_called_with("snapshot-id", "12345")

    def test_query_by_timestamp(self, mock_spark):
        query_by_timestamp(mock_spark, "test.table", "2024-01-15 10:00:00")
        mock_spark.read.option.assert_called_with("as-of-timestamp", "2024-01-15 10:00:00")

    def test_query_snapshot_sql(self, mock_spark):
        query_snapshot_sql(mock_spark, "test.table", 12345)
        sql = mock_spark.sql.call_args[0][0]
        assert "VERSION AS OF 12345" in sql

    def test_query_timestamp_sql(self, mock_spark):
        query_timestamp_sql(mock_spark, "test.table", "2024-01-15 10:00:00")
        sql = mock_spark.sql.call_args[0][0]
        assert "TIMESTAMP AS OF" in sql

    def test_get_snapshot_history(self, mock_spark):
        get_snapshot_history(mock_spark, "test.table")
        sql = mock_spark.sql.call_args[0][0]
        assert ".history" in sql
        assert "ORDER BY" in sql

    def test_get_snapshots(self, mock_spark):
        get_snapshots(mock_spark, "test.table")
        sql = mock_spark.sql.call_args[0][0]
        assert ".snapshots" in sql
