# Source Data.gov.ro Connector

A custom Airbyte source connector for Romanian government open data from [data.gov.ro](https://data.gov.ro).

## Overview

This connector fetches data from Romania's Open Data portal (powered by CKAN) and makes it available for ingestion into data warehouses via Airbyte. It handles the complexities of:

- CKAN API discovery and resource enumeration
- XLSX/CSV file downloads with automatic retry
- Date parsing and normalization (handles Romanian date formats)
- Column mapping to standardized schemas
- Memory-efficient streaming for large files (600MB+)

## Supported Streams

| Stream | Description | Source Dataset | Format |
|--------|-------------|----------------|--------|
| `seap_direct_purchases` | SEAP direct purchases (Achizitii Directe) | SEAP 2025 | XLSX |
| `seap_awarded_contracts` | SEAP awarded contracts (Contracte Atribuite) | SEAP 2025 | XLSX |
| `onrc_companies` | Trade Registry companies (Firme) | ONRC Open Data | CSV |
| `onrc_legal_reps` | Trade Registry legal representatives | ONRC Open Data | CSV |

## Configuration Parameters

| Parameter | Type | Required | Default | Description |
|-----------|------|----------|---------|-------------|
| `streams` | array | No | `["seap_direct_purchases"]` | Which streams to sync |
| `start_year` | integer | No | `2025` | Minimum year for SEAP data (2020-2026) |
| `quarters` | array | No | `["Q1","Q2","Q3","Q4"]` | Which quarters to sync for SEAP data |
| `ckan_base_url` | string | No | `https://data.gov.ro` | CKAN portal base URL |

## Adding New Data Sources

This connector can be extended to support additional datasets from data.gov.ro. To add a new data source:

### 1. Identify the Dataset

Find your dataset on data.gov.ro and note:
- The dataset ID (from the URL or API)
- The resource format (XLSX, CSV, etc.)
- The column structure and naming conventions

### 2. Create a Transformer

Create a new transformer in `source_data_gov_ro/transform/`:

```python
from .base import BaseTransformer

class MyDatasetTransformer(BaseTransformer):
    """Transformer for my-dataset."""

    # Column mappings from source to target
    column_mappings = {
        "Source Column Name": "target_column_name",
        # ...
    }

    # Column type specifications
    column_types = {
        "target_column_name": "string",
        "date_column": "date",
        "amount_column": "money",
    }
```

### 3. Create a Stream Class

Add a new stream class in `source_data_gov_ro/streams.py`:

```python
class MyDatasetStream(BaseDataGovRoStream):
    """Stream for my-dataset."""

    table_name = "my_dataset"
    dataset_id = "your-dataset-id-from-ckan"

    def get_json_schema(self) -> Mapping[str, Any]:
        return {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "properties": {
                "source_row_id": {"type": "string"},
                # ... your columns
            },
            "required": ["source_row_id"],
        }

    def get_transformer(self):
        from .transform.my_dataset import MyDatasetTransformer
        return MyDatasetTransformer()

    def should_include_resource(self, resource: dict) -> bool:
        """Filter resources to include."""
        name = resource.get("name", "")
        # Add your filtering logic
        return "MY_PATTERN" in name.upper()
```

### 4. Register the Stream

Add your stream to `source_data_gov_ro/source.py`:

```python
STREAM_MAP = {
    # existing streams...
    "my_dataset": MyDatasetStream,
}
```

### 5. Update the Spec

Add your stream to `source_data_gov_ro/spec.yaml`:

```yaml
streams:
  items:
    enum:
      # existing streams...
      - my_dataset
```

## Yearly/Quarterly vs Latest Data

### SEAP Data (Quarterly)

SEAP datasets are organized by quarter (T1, T2, T3, T4). The connector:
- Filters resources by quarter pattern in the filename
- Uses the `quarters` parameter to select which quarters to sync
- Can be configured for full-year sync or specific quarters

Example: To sync only Q1 and Q2 of 2025:
```json
{
  "streams": ["seap_direct_purchases"],
  "start_year": 2025,
  "quarters": ["Q1", "Q2"]
}
```

### ONRC Data (Latest)

ONRC datasets contain the latest snapshot of company data:
- No time filtering - syncs the entire current dataset
- `start_year` and `quarters` parameters are ignored
- Full refresh recommended (data represents current state)

## Memory Optimization for Large Files

The connector uses several strategies for handling large files (100MB-600MB+):

### Streaming Approaches (in order of preference)

1. **ssconvert** (gnumeric): If available, converts XLSX to CSV first
2. **xlsx2csv**: Python library for memory-efficient XLSX to CSV conversion
3. **openpyxl read-only mode**: Streams rows from disk without loading full file

### Batch Processing

- Default batch size: 2,000 rows for XLSX, 10,000 for CSV
- Garbage collection between batches
- Immediate yielding of records to minimize memory retention

### Recommended Memory Settings

For Kubernetes deployments:

```yaml
resources:
  requests:
    memory: "1Gi"
    cpu: "500m"
  limits:
    memory: "4Gi"  # 4Gi for 600MB files
    cpu: "2"
```

## Local Development

### Prerequisites

```bash
# Install Python dependencies
pip install -r requirements.txt

# Optional: Install gnumeric for faster XLSX conversion
brew install gnumeric  # macOS
apt-get install gnumeric  # Ubuntu/Debian
```

### Running Locally

```bash
# Check connector spec
python main.py spec

# Test connection
python main.py check --config config.json

# Discover catalog
python main.py discover --config config.json

# Read records
python main.py read --config config.json --catalog catalog.json
```

### Example config.json

```json
{
  "streams": ["seap_direct_purchases"],
  "start_year": 2025,
  "quarters": ["Q1"],
  "ckan_base_url": "https://data.gov.ro"
}
```

## Docker Build

```bash
# Build image
docker build -t source-data-gov-ro:dev .

# Test locally
docker run --rm source-data-gov-ro:dev spec

# Import into k3d
k3d image import source-data-gov-ro:dev -c local
```

## Airbyte Deployment

### Register Custom Connector

1. Open Airbyte UI
2. Go to Settings > Sources > + New Connector
3. Enter:
   - Name: `source-data-gov-ro`
   - Docker image: `source-data-gov-ro:dev`
   - Documentation URL: `https://github.com/code4romania/rodata`

### Create Source

1. Go to Sources > + New Source
2. Select "Data.gov.ro"
3. Configure streams and parameters
4. Test connection

### Create Connection

1. Go to Connections > + New Connection
2. Select your source and ClickHouse destination
3. Configure sync mode (Full Refresh recommended)
4. Run sync

## Direct Loading (Bypassing Airbyte)

For testing or when Airbyte is unavailable, use the direct loader:

```bash
python scripts/load_to_clickhouse.py \
  --dataset seap_direct_purchases \
  --host localhost \
  --port 9000 \
  --batch-size 5000
```

## Architecture

```
source-data-gov-ro/
├── main.py                 # Airbyte entrypoint
├── source_data_gov_ro/
│   ├── source.py           # Main source class
│   ├── streams.py          # Stream implementations
│   ├── spec.yaml           # Connector configuration schema
│   ├── ckan/               # CKAN API client
│   ├── transform/          # Data transformers
│   │   ├── base.py         # Base transformer class
│   │   ├── seap.py         # SEAP transformers
│   │   └── onrc.py         # ONRC transformers
│   └── utils/              # Utilities
│       ├── io.py           # File I/O helpers
│       ├── normalizers.py  # Data normalization
│       └── hashing.py      # Row ID generation
└── scripts/
    └── load_to_clickhouse.py  # Direct ClickHouse loader
```

## Troubleshooting

### OOMKilled in Kubernetes

Increase memory limits:
```yaml
resources:
  limits:
    memory: "4Gi"  # or higher for very large files
```

### Slow XLSX Processing

Install gnumeric for faster processing:
```bash
apt-get install gnumeric  # in Dockerfile
```

### Connection Timeouts

Increase download timeout in code or check network connectivity to data.gov.ro.
