# %% [markdown]
# # Partition Evolution in Apache Iceberg
#
# Change partitioning without rewriting existing data.
# Old data stays in old partitions, new data uses new partitions.

# %%
import sys
sys.path.insert(0, "../src")
from lakehouse.catalog import get_spark_session, create_namespace
from lakehouse.config import LakehouseConfig
from lakehouse.generators.sensor_data import generate_sensor_batch

spark = get_spark_session(LakehouseConfig(), "PartitionEvolutionNotebook")
create_namespace(spark, "manufacturing")

# %%
TABLE = "manufacturing.notebook_partition_demo"
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE} (
        sensor_id STRING, timestamp TIMESTAMP,
        temperature DOUBLE, line_id INT
    ) USING iceberg
    PARTITIONED BY (days(timestamp))
    TBLPROPERTIES ('format-version' = '2')
""")
print("Initial partition: days(timestamp)")

# %%
# Write data with daily partitions
df = generate_sensor_batch(spark, num_records=1000)
df.select("sensor_id", "timestamp", "temperature", "line_id").writeTo(TABLE).append()
print("Data written with daily partitions")
spark.sql(f"SELECT * FROM {TABLE}.partitions").show()

# %%
# Evolve to hourly partitions
spark.sql(f"ALTER TABLE {TABLE} REPLACE PARTITION FIELD days(timestamp) WITH hours(timestamp)")
print("Evolved to hourly partitions - no data rewrite needed!")

# %%
# Write new data - goes into hourly partitions
df2 = generate_sensor_batch(spark, num_records=500)
df2.select("sensor_id", "timestamp", "temperature", "line_id").writeTo(TABLE).append()
print("New data written with hourly partitions")
spark.sql(f"SELECT * FROM {TABLE}.partitions").show()

# %%
# Queries work transparently across both partition layouts
count = spark.sql(f"SELECT count(*) FROM {TABLE}").collect()[0][0]
print(f"Total records across both partition specs: {count}")

# %%
spark.stop()
