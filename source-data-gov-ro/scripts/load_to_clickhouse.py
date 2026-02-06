#!/usr/bin/env python3
"""
Direct loader for data.gov.ro data into ClickHouse.

This script bypasses Airbyte to directly load data into ClickHouse.
It processes files in streaming mode to minimize memory usage.

Usage:
    python scripts/load_to_clickhouse.py --dataset seap_direct_purchases

Requirements:
    pip install clickhouse-driver polars openpyxl requests pyyaml
"""

import argparse
import logging
import sys
import tempfile
from datetime import date, datetime
from pathlib import Path
from typing import Iterator

# Add parent dir to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent / "airbyte-connectors" / "source-data-gov-ro"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


def get_clickhouse_client(
    host: str = "localhost",
    port: int = 9000,
    database: str = "rodata",
    user: str = "default",
    password: str = "rodata123",
):
    """Create ClickHouse client."""
    from clickhouse_driver import Client
    return Client(
        host=host,
        port=port,
        database=database,
        user=user,
        password=password,
    )


def create_table_if_not_exists(client, table_name: str, schema: dict):
    """Create ClickHouse table if it doesn't exist."""

    # Map JSON schema types to ClickHouse types
    type_map = {
        "string": "Nullable(String)",
        "number": "Nullable(Float64)",
        "integer": "Nullable(Int64)",
    }

    columns = []
    for col_name, col_spec in schema.get("properties", {}).items():
        col_type = col_spec.get("type", "string")
        if isinstance(col_type, list):
            # Handle ["string", "null"] type
            col_type = [t for t in col_type if t != "null"][0] if len(col_type) > 1 else col_type[0]

        if col_spec.get("format") == "date":
            ch_type = "Nullable(Date)"
        else:
            ch_type = type_map.get(col_type, "Nullable(String)")

        columns.append(f"`{col_name}` {ch_type}")

    # Add metadata columns compatible with Airbyte
    columns.extend([
        "_airbyte_raw_id String DEFAULT generateUUIDv4()",
        "_airbyte_extracted_at DateTime64(3) DEFAULT now64(3)",
        "_airbyte_meta String DEFAULT '{}'",
        "_airbyte_generation_id UInt32 DEFAULT 1",
    ])

    columns_sql = ",\n    ".join(columns)

    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {table_name} (
        {columns_sql}
    ) ENGINE = MergeTree()
    ORDER BY (_airbyte_extracted_at, _airbyte_raw_id)
    """

    logger.info(f"Creating table: {table_name}")
    client.execute(create_sql)
    logger.info(f"Table created or already exists: {table_name}")


def serialize_value(value):
    """Convert Python value to ClickHouse-compatible format."""
    if value is None:
        return None
    elif isinstance(value, datetime):
        return value.date() if hasattr(value, 'date') else value
    elif isinstance(value, date):
        return value
    elif isinstance(value, (int, float)):
        return value
    else:
        return str(value)


def stream_records(stream, batch_size: int = 10000) -> Iterator[list[dict]]:
    """Stream records in batches."""
    batch = []

    for record in stream.read_records(sync_mode="full_refresh"):
        # Serialize all values
        serialized = {}
        for key, value in record.items():
            serialized[key] = serialize_value(value)

        batch.append(serialized)

        if len(batch) >= batch_size:
            yield batch
            batch = []

    if batch:
        yield batch


def load_dataset(
    dataset_name: str,
    clickhouse_host: str = "localhost",
    clickhouse_port: int = 9000,
    batch_size: int = 10000,
    truncate: bool = True,
):
    """Load a dataset into ClickHouse."""

    # Import stream classes
    from source_data_gov_ro.streams import (
        SeapDirectPurchasesStream,
        SeapAwardedContractsStream,
        OnrcCompaniesStream,
        OnrcLegalRepsStream,
    )

    # Map dataset names to stream classes
    stream_classes = {
        "seap_direct_purchases": SeapDirectPurchasesStream,
        "seap_awarded_contracts": SeapAwardedContractsStream,
        "onrc_companies": OnrcCompaniesStream,
        "onrc_legal_reps": OnrcLegalRepsStream,
    }

    if dataset_name not in stream_classes:
        raise ValueError(f"Unknown dataset: {dataset_name}. Available: {list(stream_classes.keys())}")

    # Create stream instance
    logger.info(f"Creating stream for: {dataset_name}")
    stream_class = stream_classes[dataset_name]
    stream = stream_class(
        start_year=2025,
        quarters=["Q1"],  # Just Q1 for now
        ckan_base_url="https://data.gov.ro",
    )

    # Get schema
    schema = stream.get_json_schema()
    table_name = stream.name

    # Connect to ClickHouse
    logger.info(f"Connecting to ClickHouse at {clickhouse_host}:{clickhouse_port}")
    client = get_clickhouse_client(
        host=clickhouse_host,
        port=clickhouse_port,
    )

    # Create table
    create_table_if_not_exists(client, table_name, schema)

    # Truncate if requested
    if truncate:
        logger.info(f"Truncating table: {table_name}")
        client.execute(f"TRUNCATE TABLE {table_name}")

    # Get column names from schema
    columns = list(schema.get("properties", {}).keys())

    # Insert data in batches
    total_rows = 0
    batch_num = 0

    for batch in stream_records(stream, batch_size=batch_size):
        batch_num += 1
        batch_size_actual = len(batch)

        # Prepare insert data - just the values in column order
        rows = []
        for record in batch:
            row = tuple(record.get(col) for col in columns)
            rows.append(row)

        # Build INSERT statement
        columns_sql = ", ".join(f"`{c}`" for c in columns)

        # Insert batch
        client.execute(
            f"INSERT INTO {table_name} ({columns_sql}) VALUES",
            rows,
        )

        total_rows += batch_size_actual
        logger.info(f"Batch {batch_num}: Inserted {batch_size_actual} rows (total: {total_rows})")

    logger.info(f"Completed loading {total_rows} rows into {table_name}")

    # Verify count
    result = client.execute(f"SELECT count(*) FROM {table_name}")
    final_count = result[0][0]
    logger.info(f"Final table count: {final_count}")

    return total_rows


def main():
    parser = argparse.ArgumentParser(description="Load data.gov.ro data directly to ClickHouse")
    parser.add_argument(
        "--dataset",
        required=True,
        choices=["seap_direct_purchases", "seap_awarded_contracts", "onrc_companies", "onrc_legal_reps"],
        help="Dataset to load",
    )
    parser.add_argument(
        "--host",
        default="localhost",
        help="ClickHouse host (default: localhost)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=9000,
        help="ClickHouse native port (default: 9000)",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=10000,
        help="Batch size for inserts (default: 10000)",
    )
    parser.add_argument(
        "--no-truncate",
        action="store_true",
        help="Don't truncate table before loading",
    )

    args = parser.parse_args()

    try:
        rows = load_dataset(
            dataset_name=args.dataset,
            clickhouse_host=args.host,
            clickhouse_port=args.port,
            batch_size=args.batch_size,
            truncate=not args.no_truncate,
        )
        logger.info(f"Successfully loaded {rows} rows")
    except Exception as e:
        logger.error(f"Failed to load dataset: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
