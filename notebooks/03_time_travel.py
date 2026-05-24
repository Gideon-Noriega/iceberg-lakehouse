# %% [markdown]
# # Time Travel in Apache Iceberg
#
# Query any historical version of your data by snapshot ID or timestamp.

# %%
import sys
sys.path.insert(0, "../src")
from lakehouse.catalog import get_spark_session, create_namespace
from lakehouse.config import LakehouseConfig
from lakehouse.generators.sensor_data import generate_sensor_batch

spark = get_spark_session(LakehouseConfig(), "TimeTravelNotebook")
create_namespace(spark, "manufacturing")

# %%
TABLE = "manufacturing.notebook_timetravel_demo"
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE} (
        sensor_id STRING, timestamp TIMESTAMP,
        temperature DOUBLE, line_id INT
    ) USING iceberg PARTITIONED BY (days(timestamp))
""")

# %%
# Write multiple batches to create history
snapshots = []
for batch in range(5):
    df = generate_sensor_batch(spark, num_records=100)
    df.select("sensor_id", "timestamp", "temperature", "line_id").writeTo(TABLE).append()
    snap = spark.sql(f"SELECT snapshot_id FROM {TABLE}.snapshots ORDER BY committed_at DESC LIMIT 1").collect()[0][0]
    snapshots.append(snap)
    print(f"Batch {batch+1}: snapshot_id = {snap}")

# %%
# Query historical snapshot
print(f"\nQuerying snapshot {snapshots[0]} (first batch only):")
historical = spark.sql(f"SELECT count(*) as cnt FROM {TABLE} VERSION AS OF {snapshots[0]}")
historical.show()

# %%
# Query current state
print("Current state:")
spark.sql(f"SELECT count(*) as cnt FROM {TABLE}").show()

# %%
# View complete history
print("Snapshot History:")
spark.sql(f"SELECT * FROM {TABLE}.history").show(truncate=False)

# %%
# Incremental read between snapshots
print(f"\nIncremental read (snapshot {snapshots[1]} to {snapshots[3]}):")
incremental = spark.read.option("start-snapshot-id", str(snapshots[1])).option("end-snapshot-id", str(snapshots[3])).table(TABLE)
print(f"Records added between these snapshots: {incremental.count()}")

# %%
spark.stop()
