# %% [markdown]
# # Table Maintenance in Apache Iceberg
#
# Keep your tables performant with compaction, snapshot expiry,
# manifest rewriting, and orphan file cleanup.

# %%
import sys
sys.path.insert(0, "../src")
from lakehouse.catalog import get_spark_session, create_namespace
from lakehouse.config import LakehouseConfig
from lakehouse.generators.sensor_data import generate_sensor_batch

spark = get_spark_session(LakehouseConfig(), "MaintenanceNotebook")
create_namespace(spark, "manufacturing")

# %%
TABLE = "manufacturing.notebook_maintenance_demo"
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE} (
        sensor_id STRING, timestamp TIMESTAMP,
        temperature DOUBLE, line_id INT
    ) USING iceberg PARTITIONED BY (days(timestamp))
""")

# Write many small batches to create small files
for i in range(20):
    df = generate_sensor_batch(spark, num_records=50)
    df.select("sensor_id", "timestamp", "temperature", "line_id").writeTo(TABLE).append()
print("Wrote 20 small batches (creating many small files)")

# %%
# Check file statistics before maintenance
print("Files BEFORE compaction:")
spark.sql(f"""
    SELECT file_format, count(*) as num_files,
           sum(record_count) as total_records,
           sum(file_size_in_bytes) as total_bytes,
           avg(file_size_in_bytes) as avg_file_size
    FROM {TABLE}.files
    GROUP BY file_format
""").show()

# %%
# Run compaction
print("Running compaction...")
result = spark.sql(f"""
    CALL nessie.system.rewrite_data_files(
        table => '{TABLE}',
        strategy => 'binpack',
        options => map('target-file-size-bytes', '134217728', 'min-input-files', '3')
    )
""")
result.show()

# %%
# Check files AFTER compaction
print("Files AFTER compaction:")
spark.sql(f"""
    SELECT file_format, count(*) as num_files,
           sum(record_count) as total_records,
           sum(file_size_in_bytes) as total_bytes,
           avg(file_size_in_bytes) as avg_file_size
    FROM {TABLE}.files
    GROUP BY file_format
""").show()

# %%
# Expire old snapshots
print("Snapshots before expiry:")
spark.sql(f"SELECT count(*) as snapshot_count FROM {TABLE}.snapshots").show()

spark.sql(f"""
    CALL nessie.system.expire_snapshots(
        table => '{TABLE}',
        retain_last => 3
    )
""").show()

print("Snapshots after expiry:")
spark.sql(f"SELECT count(*) as snapshot_count FROM {TABLE}.snapshots").show()

# %%
# Rewrite manifests
print("Rewriting manifests for faster planning...")
spark.sql(f"CALL nessie.system.rewrite_manifests(table => '{TABLE}')").show()

# %%
spark.stop()
