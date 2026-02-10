# Apache Druid Batch Data Ingestion

> A Python pipeline that programmatically drives Apache Druid's 11-step batch data ingestion workflow — from source connection through schema definition to task submission.

## Overview

### What is this?

This project provides a Python client that replicates the behavior of the Apache Druid web console's "Load Data" wizard. Instead of clicking through 11 steps in a browser, you define your ingestion pipeline in a YAML configuration file and run it from the command line. The pipeline connects to Druid's Sampler API to preview data at each step, builds a complete native batch ingestion spec, and submits it as a task.

### Why use this?

The Druid web console's Load Data wizard is interactive and manual. If you need to:

- **Automate** ingestion as part of a CI/CD or data pipeline
- **Reproduce** ingestion configurations across environments (dev, staging, prod)
- **Version control** your ingestion specs alongside your data pipeline code
- **Batch-configure** multiple ingestion jobs from templates

...then a programmatic approach is more appropriate than the web UI. This project gives you the same 11-step workflow with the same Sampler API previews, but driven by configuration files.

### When to use this?

Use this workflow when loading a **finite batch** of data from files or object storage into a Druid datasource. It supports:

- One-off data loads from HTTP, S3, GCS, Azure, HDFS, or local files
- Scheduled batch ingestion in automated pipelines
- Reindexing existing Druid segments with new settings

**Not suitable for:** continuous streaming ingestion (Kafka/Kinesis) or SQL-based ingestion (INSERT INTO / REPLACE INTO).

**Example use cases:**
- Load a daily CSV export from S3 into Druid with custom transforms and rollup
- Automate the ingestion of Parquet files from a data lake on a schedule
- Reindex an existing datasource with updated schema or partitioning settings

---

## Quick Start

### Prerequisites

- Python 3.10+
- A running Apache Druid cluster (for live mode; not needed for dry-run/spec generation)
- `pip` for installing dependencies

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-apache-druid-batch-data-ingestion.git
cd workflow-apache-druid-batch-data-ingestion
pip install -r requirements.txt
```

### Basic Usage

```bash
# Dry-run: generate the ingestion spec without connecting to Druid
python scripts/run_ingestion.py --config config/pipeline_config.yaml --dry-run

# Save the generated spec to a file
python scripts/run_ingestion.py --config config/pipeline_config.yaml --dry-run --output-spec spec.json

# Live: connect to Druid, preview data, and submit the ingestion task
python scripts/run_ingestion.py --config config/pipeline_config.yaml

# Override the Druid URL
python scripts/run_ingestion.py --config config/pipeline_config.yaml --druid-url http://druid-router:8888
```

---

## Project Structure

```
workflow-apache-druid-batch-data-ingestion/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── pipeline_config.yaml        # Default pipeline configuration
├── examples/
│   ├── wikipedia_http.yaml          # Wikipedia sample data from HTTP
│   ├── csv_local.yaml               # Local CSV file with transforms
│   └── s3_parquet.yaml              # S3 Parquet files with range partitioning
├── src/
│   ├── __init__.py
│   ├── pipeline.py                  # Main pipeline orchestrator
│   ├── client/
│   │   ├── __init__.py
│   │   ├── druid_client.py          # Low-level HTTP client for Druid APIs
│   │   └── sampler_client.py        # Sampler API client (data preview)
│   ├── models/
│   │   ├── __init__.py
│   │   ├── ingestion_spec.py        # Ingestion spec data model
│   │   ├── sample_response.py       # Sampler API response model
│   │   └── pipeline_config.py       # YAML pipeline configuration model
│   ├── steps/
│   │   ├── __init__.py
│   │   ├── base.py                  # Base step class and StepResult
│   │   ├── source_connection.py     # Step 2: Source connectivity test
│   │   ├── data_parsing.py          # Step 3: Format detection and parsing
│   │   ├── timestamp_config.py      # Step 4: Timestamp column selection
│   │   ├── data_transform.py        # Step 5: Expression-based transforms
│   │   ├── data_filter.py           # Step 6: Row-level filtering
│   │   ├── schema_definition.py     # Step 7: Dimensions, metrics, rollup
│   │   ├── partitioning.py          # Step 8: Segment granularity and partitions
│   │   ├── tuning.py                # Step 9: Memory and concurrency tuning
│   │   ├── publication.py           # Step 10: Datasource name and append mode
│   │   └── submission.py            # Step 11: Task submission to Overlord
│   └── utils/
│       ├── __init__.py
│       ├── spec_builder.py          # Fluent spec builder from config
│       └── cache.py                 # Sample row caching across steps
├── scripts/
│   ├── run_ingestion.py             # Main entry point
│   ├── validate_spec.py             # Spec validation utility
│   └── check_task_status.py         # Task status polling utility
└── tests/
    ├── __init__.py
    ├── test_ingestion_spec.py
    ├── test_pipeline_config.py
    ├── test_sample_response.py
    └── test_pipeline.py
```

**Why this structure?** The repository follows an ETL pipeline pattern. The `src/steps/` directory maps directly to the 11 steps of the Druid ingestion wizard, making it easy to understand, extend, or modify individual steps. The `src/client/` layer isolates HTTP concerns, `src/models/` holds data structures, and `src/utils/` provides shared helpers. Configuration and entry points are separated into `config/` and `scripts/` respectively.

---

## Configuration

All pipeline behavior is controlled through a YAML configuration file. See `config/pipeline_config.yaml` for the full annotated default.

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `druid_url` | Druid Router URL | `http://localhost:8888` |
| `source.type` | Input source type (`http`, `s3`, `local`, `google`, `azure`, `hdfs`, `inline`, `druid`) | `http` |
| `source.uris` | List of data URIs | `[]` |
| `format.type` | Data format (`json`, `csv`, `tsv`, `parquet`, `orc`, `avro_ocf`, `regex`) | `json` |
| `timestamp.column` | Column to use as the primary timestamp (`__time`) | `__time` |
| `timestamp.format` | Timestamp format pattern (`auto`, `iso`, or Joda pattern) | `auto` |
| `schema.dimensions` | Explicit dimension list (empty = auto-detect) | `[]` |
| `schema.metrics` | Metric aggregator specs | `[]` |
| `schema.rollup` | Enable pre-aggregation | `false` |
| `partitioning.segment_granularity` | Time granularity for segments (`DAY`, `HOUR`, `MONTH`, etc.) | `DAY` |
| `partitioning.type` | Secondary partition strategy (`dynamic`, `hashed`, `range`) | `dynamic` |
| `tuning.max_rows_in_memory` | Max rows buffered before disk persist | `null` (Druid default) |
| `tuning.max_num_concurrent_sub_tasks` | Parallel sub-task count | `null` (Druid default) |
| `publication.datasource` | Target Druid datasource name | `""` |
| `publication.append` | Append to existing data (vs. overwrite) | `false` |

---

## Detailed Usage

### The 11-Step Pipeline

The pipeline mirrors the Druid web console's Load Data wizard:

| Step | Name | What It Does | API Call |
|------|------|-------------|----------|
| 1 | Source Type Selection | Selects the input source type | Config only |
| 2 | Source Connection | Tests connectivity, retrieves raw data preview | `POST /druid/indexer/v1/sampler?for=connect` |
| 3 | Data Parsing | Validates format parsing, detects columns | `POST /druid/indexer/v1/sampler?for=parser` |
| 4 | Timestamp Configuration | Validates timestamp extraction | `POST /druid/indexer/v1/sampler?for=timestamp` |
| 5 | Data Transformation | Previews expression-based transforms | `POST /druid/indexer/v1/sampler?for=transform` |
| 6 | Data Filtering | Previews row-level filter results | `POST /druid/indexer/v1/sampler?for=filter` |
| 7 | Schema Definition | Previews final schema with dimensions/metrics | `POST /druid/indexer/v1/sampler?for=schema` |
| 8 | Partitioning | Configures segment granularity and partitions | Config only |
| 9 | Tuning | Sets memory limits and concurrency | Config only |
| 10 | Publication | Sets datasource name and append mode | Config only |
| 11 | Submission | Submits the ingestion task to Druid | `POST /druid/indexer/v1/task` |

### Dry-Run Mode

Generate the ingestion spec without connecting to Druid:

```bash
python scripts/run_ingestion.py --config config/pipeline_config.yaml --dry-run
```

This is useful for:
- Validating your configuration
- Generating specs for manual review
- Integrating with CI/CD (generate specs, then submit separately)

### Validating a Spec

Check a JSON ingestion spec for common issues:

```bash
python scripts/validate_spec.py spec.json
python scripts/validate_spec.py --strict spec.json    # Treat warnings as errors
```

### Monitoring a Task

After submission, poll the task status:

```bash
# Check once
python scripts/check_task_status.py --task-id index_wikipedia_abc123

# Poll until complete
python scripts/check_task_status.py --task-id index_wikipedia_abc123 --wait --interval 10
```

### Example Configurations

The `examples/` directory contains ready-to-use configurations:

- **`wikipedia_http.yaml`** — Ingest the official Druid sample dataset with rollup and hashed partitioning
- **`csv_local.yaml`** — Load a local CSV file with transforms and filters
- **`s3_parquet.yaml`** — Load Parquet files from S3 with range partitioning

```bash
python scripts/run_ingestion.py --config examples/wikipedia_http.yaml --dry-run
```

---

## Development

### Running Tests

```bash
pip install -r requirements.txt
pytest tests/ -v
```

### Code Style

The project uses standard Python conventions:
- Type hints on all public function signatures
- Docstrings following Google style
- `logging` module for all output (no print statements in library code)

---

## References

- [Apache Druid Documentation — Native Batch Ingestion](https://druid.apache.org/docs/latest/ingestion/native-batch.html)
- [Apache Druid Documentation — Ingestion Spec Reference](https://druid.apache.org/docs/latest/ingestion/ingestion-spec.html)
- [Apache Druid Documentation — Sampler API](https://druid.apache.org/docs/latest/api-reference/data-ingestion-api)
- [Apache Druid Source Repository](https://github.com/apache/druid)

---

## License

Apache License 2.0
