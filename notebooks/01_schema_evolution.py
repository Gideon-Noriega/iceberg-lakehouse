# %% [markdown]
# # Schema Evolution in Apache Iceberg
#
# This notebook demonstrates how Iceberg handles schema changes without
# requiring data rewrites or table recreation.

# %%
import sys
sys.path.insert(0, "../src")
from lakehouse.catalog import get_spark_session, create_namespace
from lakehouse.config import LakehouseConfig
from lakehouse.generators.sensor_data import generate_sensor_batch

config = LakehouseConfig()
spark = get_spark_session(config, "SchemaEvolutionNotebook")

# %%
# Create namespace and initial table
create_namespace(spark, "manufacturing")
TABLE = "manufacturing.notebook_schema_demo"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE} (
        sensor_id STRING, timestamp TIMESTAMP,
        temperature DOUBLE, pressure DOUBLE, line_id INT
    ) USING iceberg
    PARTITIONED BY (days(timestamp))
""")
print("Table created with initial schema:")
spark.sql(f"DESCRIBE {TABLE}").show()

# %%
# Insert initial data
df = generate_sensor_batch(spark, num_records=500)
df.select("sensor_id", "timestamp", "temperature", "pressure", "line_id").writeTo(TABLE).append()
print(f"Inserted {spark.sql(f'SELECT count(*) FROM {TABLE}').collect()[0][0]} records")

# %%
# Add a new column - existing data will show NULL
spark.sql(f"ALTER TABLE {TABLE} ADD COLUMNS (humidity DOUBLE COMMENT 'Relative humidity')")
print("Schema after adding humidity column:")
spark.sql(f"DESCRIBE {TABLE}").show()

# %%
# Query shows NULLs for old data in new column
spark.sql(f"SELECT sensor_id, temperature, humidity FROM {TABLE} LIMIT 5").show()

# %%
# Rename column
spark.sql(f"ALTER TABLE {TABLE} RENAME COLUMN temperature TO temp_celsius")
print("After rename:")
spark.sql(f"DESCRIBE {TABLE}").show()

# %%
# View schema evolution history via snapshots
spark.sql(f"SELECT * FROM {TABLE}.history").show(truncate=False)

# %%
spark.stop()
