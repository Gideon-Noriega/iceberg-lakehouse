# Architecture

## System Overview

The Iceberg Lakehouse is designed for high-volume IoT sensor data from a manufacturing
plant. It demonstrates production patterns for managing time-series data at scale.

## Data Flow

```
Sensors (simulated) --> Spark Ingestion --> Iceberg Tables --> Query Layer (Dremio)
                                                |
                                          Nessie Catalog
                                          (versioning)
                                                |
                                          MinIO Storage
                                          (S3-compatible)
```

## Table Design

### manufacturing.sensor_readings (primary table)

| Column | Type | Description |
|--------|------|-------------|
| sensor_id | STRING | Unique sensor identifier (format: sensor-L{line}-{type}-{uuid}) |
| timestamp | TIMESTAMP | Reading time in UTC |
| temperature | DOUBLE | Temperature in Celsius |
| pressure | DOUBLE | Pressure in PSI |
| vibration | DOUBLE | Vibration amplitude (mm/s) |
| line_id | INT | Production line (1-10) |
| status | STRING | OK, WARN, FAULT |

**Partitioning:** `days(timestamp), line_id`
**Format:** Parquet with ZSTD compression
**Table Format Version:** 2 (supports row-level deletes)

## Catalog Strategy

We use **Nessie** as the Iceberg catalog because it provides:

1. **Git-like versioning** - branches, tags, merges for data
2. **Multi-table transactions** - atomic changes across tables
3. **Audit trail** - complete history of every catalog change
4. **Zero-copy branching** - create isolated environments instantly

### Branch Strategy

```
main (production)
  |-- etl_audit_{date}     (WAP: write here, validate, then publish)
  |-- feature_{name}       (testing new schemas/transforms)
  |-- rollback_{snapshot}  (quick recovery)
```

## Maintenance Schedule

| Operation | Frequency | Purpose |
|-----------|-----------|---------|
| Compaction | Every 6 hours | Merge small files into ~256MB targets |
| Snapshot Expiry | Daily | Remove snapshots older than 7 days (keep 5) |
| Manifest Rewrite | Weekly | Optimize query planning |
| Orphan Cleanup | Weekly | Remove unreferenced data files |

## Storage Layout (MinIO)

```
s3://warehouse/iceberg/
  manufacturing/
    sensor_readings/
      metadata/
        v1.metadata.json
        snap-{id}.avro       (snapshot files)
        {uuid}-m0.avro       (manifest lists)
      data/
        timestamp_day=2024-01-15/line_id=1/
          {uuid}.parquet
        timestamp_day=2024-01-15/line_id=2/
          {uuid}.parquet
```

## Performance Considerations

1. **Partition pruning** - Queries filtered by time/line skip irrelevant files
2. **Column pruning** - Parquet format reads only requested columns
3. **Min/max statistics** - File-level stats enable further data skipping
4. **Sorted compaction** - Z-order or sort for multi-dimensional queries
5. **Manifest caching** - Reduce metadata reads for repeated queries

## Security Model

- **Nessie auth** - Configurable (NONE for dev, OAuth2 for prod)
- **MinIO policies** - Bucket-level access control
- **Spark** - Kerberos/token-based auth in production
- **Row-level security** - Via views with Spark SQL predicates
