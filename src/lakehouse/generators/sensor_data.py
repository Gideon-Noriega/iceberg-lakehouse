"""Realistic IoT sensor data generator for manufacturing plant simulation."""
from __future__ import annotations
import random
import uuid
from datetime import datetime, timedelta
from typing import Any
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType,
    DoubleType, IntegerType, LongType, FloatType,
)

SENSOR_TYPES = ["temperature", "pressure", "vibration", "humidity", "power"]
PRODUCTION_LINES = list(range(1, 11))  # 10 production lines
STATUSES = ["OK", "WARN", "FAULT"]
STATUS_WEIGHTS = [0.85, 0.12, 0.03]

SENSOR_RANGES = {
    "temperature": (15.0, 95.0),
    "pressure": (14.0, 150.0),
    "vibration": (0.01, 25.0),
    "humidity": (20.0, 90.0),
    "power": (50.0, 5000.0),
}

BASE_SCHEMA = StructType([
    StructField("sensor_id", StringType(), False),
    StructField("timestamp", TimestampType(), False),
    StructField("temperature", DoubleType(), True),
    StructField("pressure", DoubleType(), True),
    StructField("vibration", DoubleType(), True),
    StructField("line_id", IntegerType(), False),
    StructField("status", StringType(), True),
])

EXTENDED_SCHEMA = StructType([
    StructField("sensor_id", StringType(), False),
    StructField("timestamp", TimestampType(), False),
    StructField("temperature", DoubleType(), True),
    StructField("pressure", DoubleType(), True),
    StructField("vibration", DoubleType(), True),
    StructField("line_id", IntegerType(), False),
    StructField("status", StringType(), True),
    StructField("humidity", DoubleType(), True),
    StructField("power_watts", DoubleType(), True),
])

def _generate_sensor_id(line_id: int, sensor_type: str) -> str:
    """Generate a deterministic sensor ID."""
    return f"sensor-L{line_id:02d}-{sensor_type}-{uuid.uuid4().hex[:8]}"

def _generate_reading(sensor_type: str) -> float:
    """Generate a realistic sensor reading with occasional anomalies."""
    low, high = SENSOR_RANGES.get(sensor_type, (0.0, 100.0))
    base = random.uniform(low, high)
    # 5% chance of anomalous reading
    if random.random() < 0.05:
        base *= random.uniform(1.5, 2.5)
    return round(base, 4)

def generate_sensor_batch(
    spark: SparkSession,
    num_records: int = 1000,
    start_time: datetime | None = None,
    include_humidity: bool = False,
) -> DataFrame:
    """Generate a batch of sensor readings.

    Args:
        spark: Active SparkSession.
        num_records: Number of records to generate.
        start_time: Start timestamp (defaults to now - 1 hour).
        include_humidity: Include humidity and power columns.

    Returns:
        DataFrame with generated sensor data.
    """
    if start_time is None:
        start_time = datetime.utcnow() - timedelta(hours=1)

    records: list[dict[str, Any]] = []
    for i in range(num_records):
        line_id = random.choice(PRODUCTION_LINES)
        sensor_type = random.choice(SENSOR_TYPES)
        ts = start_time + timedelta(seconds=i * 3.6)
        status = random.choices(STATUSES, weights=STATUS_WEIGHTS, k=1)[0]

        record: dict[str, Any] = {
            "sensor_id": _generate_sensor_id(line_id, sensor_type),
            "timestamp": ts,
            "temperature": _generate_reading("temperature"),
            "pressure": _generate_reading("pressure"),
            "vibration": _generate_reading("vibration"),
            "line_id": line_id,
            "status": status,
        }
        if include_humidity:
            record["humidity"] = _generate_reading("humidity")
            record["power_watts"] = _generate_reading("power")
        records.append(record)

    schema = EXTENDED_SCHEMA if include_humidity else BASE_SCHEMA
    return spark.createDataFrame(records, schema=schema)

def generate_time_series(
    spark: SparkSession,
    days: int = 7,
    records_per_day: int = 10000,
) -> DataFrame:
    """Generate multi-day time series data for time travel demos."""
    all_records: list[dict[str, Any]] = []
    base_time = datetime.utcnow() - timedelta(days=days)

    for day in range(days):
        day_start = base_time + timedelta(days=day)
        for i in range(records_per_day):
            line_id = random.choice(PRODUCTION_LINES)
            ts = day_start + timedelta(seconds=i * (86400 / records_per_day))
            all_records.append({
                "sensor_id": _generate_sensor_id(line_id, "temperature"),
                "timestamp": ts,
                "temperature": _generate_reading("temperature"),
                "pressure": _generate_reading("pressure"),
                "vibration": _generate_reading("vibration"),
                "line_id": line_id,
                "status": random.choices(STATUSES, weights=STATUS_WEIGHTS, k=1)[0],
            })

    return spark.createDataFrame(all_records, schema=BASE_SCHEMA)
