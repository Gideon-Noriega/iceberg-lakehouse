"""Tests for schema evolution operations."""
import pytest
from unittest.mock import MagicMock, call

import sys
sys.path.insert(0, "src")
from lakehouse.schema_evolution import (
    create_initial_table,
    add_columns,
    rename_column,
    widen_column_type,
    add_nested_struct,
    drop_column,
)

@pytest.mark.unit
class TestSchemaEvolution:
    def test_create_initial_table(self, mock_spark):
        """Test initial table creation SQL."""
        create_initial_table(mock_spark)
        mock_spark.sql.assert_called_once()
        sql_call = mock_spark.sql.call_args[0][0]
        assert "CREATE TABLE IF NOT EXISTS" in sql_call
        assert "sensor_id" in sql_call
        assert "PARTITIONED BY" in sql_call

    def test_add_columns(self, mock_spark):
        """Test adding columns."""
        add_columns(mock_spark)
        sql_call = mock_spark.sql.call_args[0][0]
        assert "ADD COLUMNS" in sql_call
        assert "humidity" in sql_call
        assert "power_watts" in sql_call

    def test_rename_column(self, mock_spark):
        """Test column rename."""
        rename_column(mock_spark)
        sql_call = mock_spark.sql.call_args[0][0]
        assert "RENAME COLUMN" in sql_call
        assert "vibration" in sql_call
        assert "vibration_amplitude_mms" in sql_call

    def test_widen_column_type(self, mock_spark):
        """Test column type widening."""
        widen_column_type(mock_spark)
        sql_call = mock_spark.sql.call_args[0][0]
        assert "ALTER COLUMN" in sql_call
        assert "BIGINT" in sql_call

    def test_add_nested_struct(self, mock_spark):
        """Test adding nested struct."""
        add_nested_struct(mock_spark)
        sql_call = mock_spark.sql.call_args[0][0]
        assert "STRUCT" in sql_call
        assert "firmware_version" in sql_call

    def test_drop_column(self, mock_spark):
        """Test column drop."""
        drop_column(mock_spark)
        sql_call = mock_spark.sql.call_args[0][0]
        assert "DROP COLUMN" in sql_call
        assert "status" in sql_call
