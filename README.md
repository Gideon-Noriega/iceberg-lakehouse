# Iceberg Lakehouse - IoT Sensor Data Platform

A production-grade Apache Iceberg lakehouse for high-volume IoT sensor data.

## Architecture

```
Sensors --> Spark Ingestion --> Iceberg Tables --> Dremio (Query)
                |                    |                        
                v                    v                        
          Nessie Catalog       MinIO Storage                  
          (Git-like)           (S3-compatible)                
```

## Features

### Core Iceberg Capabilities
- **Schema Evolution** - Add, rename, drop, reorder columns without data rewrite
- **Partition Evolution** - Change partitioning transparently
- **Hidden Partitioning** - year, month, day, hour, bucket, truncate transforms
- **Time Travel** - Query historical snapshots by ID or timestamp
- **Row-level Operations** - Merge-on-read and copy-on-write modes

### Table Maintenance
- **Compaction** - Rewrite small files into optimally-sized files
- **Snapshot Expiry** - Remove old snapshots and associated data files
- **Manifest Rewrite** - Optimize manifest files for faster planning
- **Orphan File Cleanup** - Remove unreferenced files from storage

### Catalog and Governance
- **Nessie Catalog** - Git-like versioning (branches, tags, merges)
- **Branching** - Isolated write environments for testing/auditing
- **Tagging** - Immutable references to specific table states
- **WAP Pattern** - Write-Audit-Publish workflow for data quality

### Metadata and Observability
- **Snapshot History** - Full lineage of every table change
- **Manifest Inspection** - Understand file organization
- **Partition Stats** - Data distribution across partitions
- **File-level Metrics** - Size, record counts, column stats

## Use Case: Manufacturing IoT

This project simulates a manufacturing plant with:
- **500+ sensors** across 10 production lines
- **Temperature, pressure, vibration, humidity** readings
- **~1M records/day** ingestion rate (simulated)
- **Schema changes** as new sensor types are deployed
- **Regulatory compliance** requiring data retention and auditing

## Quick Start

### Prerequisites
- Docker and Docker Compose
- Python 3.10+
- Make

### Launch Infrastructure

```bash
cp .env.example .env
make up
make wait
make setup
make demo
```

### Individual Features

```bash
make schema-evolution      # Demonstrate schema changes
make partition-evolution   # Demonstrate partition changes
make time-travel           # Query historical data
make maintenance           # Run compaction + expiry
make branching             # WAP and branch workflows
make metadata              # Inspect table metadata
```

### Testing

```bash
make test         # Run all tests
make test-unit    # Unit tests only
make lint         # Ruff + mypy
```

## Services

| Service | Port | Purpose |
|---------|------|---------|
| Spark Master | 8080 | Spark UI |
| MinIO | 9000/9001 | S3-compatible object storage |
| Nessie | 19120 | Iceberg catalog with git semantics |
| Dremio | 9047 | SQL query engine |

## Configuration

All configuration is managed through environment variables (`.env.example`):

- `NESSIE_URI` - Nessie catalog endpoint
- `MINIO_ENDPOINT` - MinIO S3 endpoint
- `WAREHOUSE_PATH` - S3 warehouse location
- `SPARK_MASTER` - Spark cluster URL

## Project Structure

```
iceberg-lakehouse/
├── pyproject.toml          # Dependencies and build config
├── Makefile                # Task runner
├── docker-compose.yml      # Infrastructure services
├── configs/                # Spark and Nessie configuration
├── src/lakehouse/          # Core library modules
│   ├── config.py           # Configuration management
│   ├── catalog.py          # Catalog operations
│   ├── schema_evolution.py # Schema change demos
│   ├── partition_evolution.py
│   ├── time_travel.py      # Historical queries
│   ├── maintenance.py      # Compaction, expiry, etc.
│   ├── branching.py        # WAP, branches, tags
│   ├── row_level_ops.py    # MoR/CoW operations
│   ├── metadata.py         # Metadata queries
│   └── generators/         # Test data generators
├── scripts/                # Setup and maintenance scripts
├── tests/                  # Pytest test suite
├── notebooks/              # Interactive exploration (.py)
└── docs/                   # Architecture documentation
```

## License

MIT
