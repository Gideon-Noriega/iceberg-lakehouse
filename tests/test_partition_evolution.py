"""Tests for partition evolution operations."""
import pytest
from unittest.mock import MagicMock

import sys
sys.path.insert(0, "src")
from lakehouse.partition_evolution import (
    create_table_with_daily_partitions,
    evolve_to_hourly_partitions,
    add_bucket_partition,
    add_truncate_partition,
    drop_partition_field,
)

@pytest.mark.unit
class TestPartitionEvolution:
    def test_create_daily_partitions(self, mock_spark):
        create_table_with_daily_partitions(mock_spark)
        sql = mock_spark.sql.call_args[0][0]
        assert "PARTITIONED BY (days(timestamp))" in sql

    def test_evolve_to_hourly(self, mock_spark):
        evolve_to_hourly_partitions(mock_spark)
        sql = mock_spark.sql.call_args[0][0]
        assert "REPLACE PARTITION FIELD" in sql
        assert "hours(timestamp)" in sql

    def test_add_bucket_partition(self, mock_spark):
        add_bucket_partition(mock_spark)
        sql = mock_spark.sql.call_args[0][0]
        assert "ADD PARTITION FIELD" in sql
        assert "bucket(16, sensor_id)" in sql

    def test_add_truncate_partition(self, mock_spark):
        add_truncate_partition(mock_spark)
        sql = mock_spark.sql.call_args[0][0]
        assert "truncate(2, region)" in sql

    def test_drop_partition_field(self, mock_spark):
        drop_partition_field(mock_spark)
        sql = mock_spark.sql.call_args[0][0]
        assert "DROP PARTITION FIELD" in sql
