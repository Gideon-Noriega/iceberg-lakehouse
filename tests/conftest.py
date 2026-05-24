"""Pytest configuration and shared fixtures."""
import os
import pytest
from unittest.mock import MagicMock, patch
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark():
    """Create a local SparkSession for testing."""
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("IcebergLakehouseTests")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.test_catalog", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.test_catalog.type", "hadoop")
        .config("spark.sql.catalog.test_catalog.warehouse", "/tmp/iceberg-test-warehouse")
        .config("spark.sql.defaultCatalog", "test_catalog")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )
    yield session
    session.stop()

@pytest.fixture
def mock_spark():
    """Create a mocked SparkSession for unit tests."""
    return MagicMock(spec=SparkSession)

@pytest.fixture(autouse=True)
def env_setup(monkeypatch):
    """Set test environment variables."""
    monkeypatch.setenv("NESSIE_URI", "http://localhost:19120/api/v1")
    monkeypatch.setenv("MINIO_ENDPOINT", "http://localhost:9000")
    monkeypatch.setenv("MINIO_ACCESS_KEY", "admin")
    monkeypatch.setenv("MINIO_SECRET_KEY", "password123")
    monkeypatch.setenv("WAREHOUSE_PATH", "s3a://warehouse/iceberg-test")
    monkeypatch.setenv("CATALOG_NAME", "test_catalog")
