"""Tests for branching and tagging operations."""
import pytest
from unittest.mock import MagicMock

import sys
sys.path.insert(0, "src")
from lakehouse.branching import (
    create_branch,
    create_tag,
    drop_branch,
    write_to_branch,
)

@pytest.mark.unit
class TestBranching:
    def test_create_branch(self, mock_spark):
        create_branch(mock_spark, "test.table", "feature_branch")
        sql = mock_spark.sql.call_args[0][0]
        assert "CREATE BRANCH" in sql
        assert "feature_branch" in sql

    def test_create_tag(self, mock_spark):
        create_tag(mock_spark, "test.table", "v1_release", snapshot_id=12345)
        sql = mock_spark.sql.call_args[0][0]
        assert "CREATE TAG" in sql
        assert "v1_release" in sql
        assert "12345" in sql

    def test_create_tag_no_snapshot(self, mock_spark):
        create_tag(mock_spark, "test.table", "latest_tag")
        sql = mock_spark.sql.call_args[0][0]
        assert "CREATE TAG" in sql
        assert "VERSION" not in sql

    def test_drop_branch(self, mock_spark):
        drop_branch(mock_spark, "test.table", "old_branch")
        sql = mock_spark.sql.call_args[0][0]
        assert "DROP BRANCH" in sql
        assert "old_branch" in sql
