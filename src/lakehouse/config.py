"""Configuration management for the Iceberg Lakehouse."""
from __future__ import annotations
import os
from dataclasses import dataclass, field
from typing import Any

@dataclass(frozen=True)
class SparkConfig:
    master: str = field(default_factory=lambda: os.getenv("SPARK_MASTER", "local[*]"))
    driver_memory: str = field(default_factory=lambda: os.getenv("SPARK_DRIVER_MEMORY", "4g"))
    executor_memory: str = field(default_factory=lambda: os.getenv("SPARK_EXECUTOR_MEMORY", "4g"))
    app_name: str = "IcebergLakehouse"

@dataclass(frozen=True)
class NessieConfig:
    uri: str = field(default_factory=lambda: os.getenv("NESSIE_URI", "http://localhost:19120/api/v1"))
    default_branch: str = field(default_factory=lambda: os.getenv("NESSIE_DEFAULT_BRANCH", "main"))
    auth_type: str = "NONE"

@dataclass(frozen=True)
class MinIOConfig:
    endpoint: str = field(default_factory=lambda: os.getenv("MINIO_ENDPOINT", "http://localhost:9000"))
    access_key: str = field(default_factory=lambda: os.getenv("MINIO_ACCESS_KEY", "admin"))
    secret_key: str = field(default_factory=lambda: os.getenv("MINIO_SECRET_KEY", "password123"))
    bucket: str = field(default_factory=lambda: os.getenv("MINIO_BUCKET", "warehouse"))

@dataclass(frozen=True)
class LakehouseConfig:
    spark: SparkConfig = field(default_factory=SparkConfig)
    nessie: NessieConfig = field(default_factory=NessieConfig)
    minio: MinIOConfig = field(default_factory=MinIOConfig)
    warehouse_path: str = field(default_factory=lambda: os.getenv("WAREHOUSE_PATH", "s3a://warehouse/iceberg"))
    catalog_name: str = field(default_factory=lambda: os.getenv("CATALOG_NAME", "nessie"))

    def spark_catalog_properties(self) -> dict[str, str]:
        cat = self.catalog_name
        return {
            f"spark.sql.catalog.{cat}": "org.apache.iceberg.spark.SparkCatalog",
            f"spark.sql.catalog.{cat}.catalog-impl": "org.apache.iceberg.nessie.NessieCatalog",
            f"spark.sql.catalog.{cat}.uri": self.nessie.uri,
            f"spark.sql.catalog.{cat}.ref": self.nessie.default_branch,
            f"spark.sql.catalog.{cat}.authentication.type": self.nessie.auth_type,
            f"spark.sql.catalog.{cat}.warehouse": self.warehouse_path,
            f"spark.sql.catalog.{cat}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
            f"spark.sql.catalog.{cat}.s3.endpoint": self.minio.endpoint,
            f"spark.sql.catalog.{cat}.s3.path-style-access": "true",
            "spark.sql.defaultCatalog": cat,
            "spark.hadoop.fs.s3a.endpoint": self.minio.endpoint,
            "spark.hadoop.fs.s3a.access.key": self.minio.access_key,
            "spark.hadoop.fs.s3a.secret.key": self.minio.secret_key,
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        }

    def spark_session_config(self) -> dict[str, Any]:
        config: dict[str, Any] = {
            "spark.master": self.spark.master,
            "spark.driver.memory": self.spark.driver_memory,
            "spark.executor.memory": self.spark.executor_memory,
            "spark.sql.extensions": (
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
                "org.projectnessie.spark.extensions.NessieSparkSessionExtensions"
            ),
            "spark.sql.adaptive.enabled": "true",
            "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        }
        config.update(self.spark_catalog_properties())
        return config
