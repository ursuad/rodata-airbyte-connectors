"""Shared base stream implementation for data.gov.ro CKAN connectors.

This module contains the common functionality shared across all single-dataset
connectors. Each connector imports from here to avoid code duplication.
"""

import gc
import logging
import re
import subprocess
import tempfile
from abc import abstractmethod
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional

import polars as pl
import requests
from airbyte_cdk.sources.streams import Stream

logger = logging.getLogger("airbyte")


class BaseDataGovRoStream(Stream):
    """Base stream class for data.gov.ro datasets.

    Provides common functionality for:
    - CKAN API interaction
    - File downloading with retry logic
    - XLSX/CSV streaming for large files (600MB+)
    - Record serialization
    - Batch processing with memory management
    """

    # Subclasses must set these
    primary_key = "source_row_id"
    dataset_id: str = ""
    table_name: str = ""

    def __init__(
        self,
        ckan_base_url: str = "https://data.gov.ro",
        **kwargs,
    ):
        super().__init__()
        self.ckan_base_url = ckan_base_url

    @property
    def name(self) -> str:
        return self.table_name

    @abstractmethod
    def get_json_schema(self) -> Mapping[str, Any]:
        """Return JSON schema for this stream."""
        pass

    @abstractmethod
    def get_transformer(self):
        """Return the appropriate transformer instance."""
        pass

    def should_include_resource(self, resource: dict) -> bool:
        """Check if this resource should be included based on filters.

        Override in subclasses to implement dataset-specific filtering.
        """
        return True

    def download_file(self, url: str, dest_path: Path, timeout: int = 300) -> bool:
        """Download a file from URL to destination path with retry logic."""
        max_retries = 3

        for attempt in range(max_retries):
            try:
                logger.info(f"Downloading: {url} (attempt {attempt + 1}/{max_retries})")
                response = requests.get(url, stream=True, timeout=timeout)
                response.raise_for_status()

                with open(dest_path, "wb") as f:
                    for chunk in response.iter_content(chunk_size=8192):
                        if chunk:
                            f.write(chunk)

                size_mb = dest_path.stat().st_size / (1024 * 1024)
                logger.info(f"Downloaded {size_mb:.1f} MB to {dest_path.name}")
                return True

            except requests.exceptions.Timeout:
                logger.warning(f"Download timeout (attempt {attempt + 1})")
                if attempt == max_retries - 1:
                    return False
            except Exception as e:
                logger.error(f"Download failed: {e}")
                if attempt == max_retries - 1:
                    return False

        return False

    def serialize_record(self, row: dict) -> dict:
        """Convert a Polars row to a JSON-serializable dict."""
        serialized = {}
        for key, value in row.items():
            if isinstance(value, date):
                serialized[key] = value.isoformat()
            elif isinstance(value, datetime):
                serialized[key] = value.isoformat()
            elif value is None:
                serialized[key] = None
            else:
                serialized[key] = value
        return serialized

    def read_records(
        self,
        sync_mode,
        cursor_field: list[str] = None,
        stream_slice: Mapping[str, Any] = None,
        stream_state: Mapping[str, Any] = None,
    ) -> Iterable[Mapping[str, Any]]:
        """Fetch and yield records from data.gov.ro."""
        from .ckan_client import CKANClient

        client = CKANClient(base_url=self.ckan_base_url)
        transformer = self.get_transformer()

        # Get dataset metadata
        logger.info(f"Fetching dataset: {self.dataset_id}")
        dataset = client.get_dataset(self.dataset_id)
        logger.info(f"Found {len(dataset.resources)} resources in dataset")

        for resource in dataset.resources:
            # Check if we should process this resource
            if not self.should_include_resource(resource.__dict__):
                logger.info(f"Skipping resource: {resource.name}")
                continue

            logger.info(f"Processing resource: {resource.name}")

            with tempfile.TemporaryDirectory() as tmpdir:
                # Determine file extension
                ext = resource.format.lower() if resource.format else "dat"
                file_path = Path(tmpdir) / f"{resource.id}.{ext}"

                # Download file
                if not self.download_file(resource.url, file_path):
                    logger.warning(f"Failed to download: {resource.name}")
                    continue

                try:
                    # Use streaming mode for XLSX to reduce memory
                    if ext in ("xlsx", "xls"):
                        yield from self._stream_xlsx_records(
                            file_path=file_path,
                            resource=resource,
                            transformer=transformer,
                        )
                    elif ext == "csv":
                        yield from self._stream_csv_records(
                            file_path=file_path,
                            resource=resource,
                            transformer=transformer,
                        )
                    else:
                        # Use regular transform for other formats
                        result = transformer.transform(
                            path=file_path,
                            resource_id=resource.id,
                            resource_url=resource.url,
                        )

                        logger.info(
                            f"Transformed {result.row_count} rows from {resource.name}"
                        )

                        if result.warnings:
                            for warning in result.warnings:
                                logger.warning(f"Transform warning: {warning}")

                        # Yield serialized records
                        for row in result.df.iter_rows(named=True):
                            yield self.serialize_record(row)

                except Exception as e:
                    logger.error(f"Transform failed for {resource.name}: {e}")
                    import traceback
                    logger.error(traceback.format_exc())
                    continue

    def _stream_csv_records(
        self,
        file_path: Path,
        resource,
        transformer,
    ) -> Iterable[Mapping[str, Any]]:
        """Stream CSV records in memory-efficient chunks."""
        from .normalizers import extract_period_from_filename

        source_period = extract_period_from_filename(file_path.name) or "unknown"

        yield from self._process_csv_in_chunks(
            file_path, resource, transformer, source_period
        )

    def _stream_xlsx_records(
        self,
        file_path: Path,
        resource,
        transformer,
    ) -> Iterable[Mapping[str, Any]]:
        """
        Stream XLSX records using a memory-efficient approach.

        Strategy for large files (>50MB):
        1. Try ssconvert (gnumeric) to convert XLSX->CSV
        2. Try xlsx2csv Python library if available
        3. Fall back to openpyxl read-only streaming mode
        """
        from .normalizers import extract_period_from_filename

        source_period = extract_period_from_filename(file_path.name) or "unknown"
        file_size_mb = file_path.stat().st_size / (1024 * 1024)
        csv_path = file_path.with_suffix('.csv')

        logger.info(f"Processing XLSX file: {file_size_mb:.1f} MB")

        # For large files, try to convert to CSV first
        if file_size_mb > 50:
            # Try ssconvert (gnumeric)
            try:
                result = subprocess.run(
                    ['ssconvert', str(file_path), str(csv_path)],
                    capture_output=True,
                    timeout=600,
                )
                if result.returncode == 0 and csv_path.exists():
                    logger.info(f"Converted XLSX to CSV via ssconvert")
                    gc.collect()
                    yield from self._process_csv_in_chunks(
                        csv_path, resource, transformer, source_period
                    )
                    return
            except (FileNotFoundError, subprocess.TimeoutExpired) as e:
                logger.info(f"ssconvert not available: {e}")

            # Try xlsx2csv
            try:
                from xlsx2csv import Xlsx2csv
                logger.info("Converting XLSX to CSV via xlsx2csv...")
                Xlsx2csv(str(file_path), outputencoding="utf-8").convert(str(csv_path))
                if csv_path.exists():
                    logger.info("Converted XLSX to CSV via xlsx2csv")
                    gc.collect()
                    yield from self._process_csv_in_chunks(
                        csv_path, resource, transformer, source_period
                    )
                    return
            except ImportError:
                logger.info("xlsx2csv not available")
            except Exception as e:
                logger.warning(f"xlsx2csv conversion failed: {e}")

        # Fall back to openpyxl streaming
        logger.info(f"Using openpyxl streaming mode")
        yield from self._stream_xlsx_with_openpyxl(
            file_path, resource, transformer, source_period
        )

    def _process_csv_in_chunks(
        self,
        csv_path: Path,
        resource,
        transformer,
        source_period: str,
    ) -> Iterable[Mapping[str, Any]]:
        """Process CSV file in memory-efficient chunks using Polars."""
        batch_size = 10000
        gc_interval = 10
        total_rows = 0
        batch_num = 0

        try:
            logger.info(f"Scanning CSV file: {csv_path}")

            # Get total row count
            total_count = pl.scan_csv(
                csv_path, ignore_errors=True
            ).select(pl.len()).collect().item()

            logger.info(f"CSV has {total_count} rows, processing in batches of {batch_size}")

            for start in range(0, total_count, batch_size):
                batch_num += 1

                batch_df = pl.scan_csv(
                    csv_path,
                    ignore_errors=True,
                    infer_schema_length=10000,
                ).slice(start, batch_size).collect()

                # Apply transformations
                batch_df, map_warnings = transformer.map_columns(batch_df)
                if batch_num == 1:
                    for warning in map_warnings:
                        logger.warning(f"Transform warning: {warning}")

                batch_df, _ = transformer.normalize_columns(batch_df)
                batch_df = transformer.add_metadata_columns(
                    batch_df, resource.id, resource.url, source_period
                )
                batch_df = transformer.add_row_ids(batch_df, resource.id)

                total_rows += len(batch_df)

                if batch_num % 10 == 0:
                    logger.info(f"Processed batch {batch_num}: {total_rows}/{total_count} rows")

                for row in batch_df.iter_rows(named=True):
                    yield self.serialize_record(row)

                del batch_df
                if batch_num % gc_interval == 0:
                    gc.collect()

            logger.info(f"Transformed {total_rows} rows from CSV")

        except Exception as e:
            logger.error(f"CSV processing failed: {e}")
            raise

    def _stream_xlsx_with_openpyxl(
        self,
        file_path: Path,
        resource,
        transformer,
        source_period: str,
    ) -> Iterable[Mapping[str, Any]]:
        """Stream XLSX records using openpyxl in read-only mode."""
        from openpyxl import load_workbook

        batch_size = 2000
        gc_interval = 5

        logger.info(f"Opening XLSX in streaming mode: {file_path}")
        wb = load_workbook(file_path, read_only=True, data_only=True)
        ws = wb.active

        rows_iter = ws.iter_rows(values_only=True)

        headers = next(rows_iter, None)
        if headers is None:
            wb.close()
            return

        headers = [str(h).strip() if h else f"col_{i}" for i, h in enumerate(headers)]
        logger.info(f"Found {len(headers)} columns")

        total_rows = 0
        batch = []
        batch_num = 0

        for row in rows_iter:
            row_dict = {}
            for i, value in enumerate(row):
                if i < len(headers):
                    row_dict[headers[i]] = value
            batch.append(row_dict)

            if len(batch) >= batch_size:
                batch_num += 1
                batch_df = pl.DataFrame(batch)
                batch = []

                batch_df, _ = transformer.map_columns(batch_df)
                batch_df, _ = transformer.normalize_columns(batch_df)
                batch_df = transformer.add_metadata_columns(
                    batch_df, resource.id, resource.url, source_period
                )
                batch_df = transformer.add_row_ids(batch_df, resource.id)

                total_rows += len(batch_df)

                if batch_num % 10 == 0:
                    logger.info(f"Processed batch {batch_num}: {total_rows} rows")

                for row in batch_df.iter_rows(named=True):
                    yield self.serialize_record(row)

                del batch_df
                if batch_num % gc_interval == 0:
                    gc.collect()

        # Process remaining rows
        if batch:
            batch_num += 1
            batch_df = pl.DataFrame(batch)
            del batch

            batch_df, _ = transformer.map_columns(batch_df)
            batch_df, _ = transformer.normalize_columns(batch_df)
            batch_df = transformer.add_metadata_columns(
                batch_df, resource.id, resource.url, source_period
            )
            batch_df = transformer.add_row_ids(batch_df, resource.id)

            total_rows += len(batch_df)
            for row in batch_df.iter_rows(named=True):
                yield self.serialize_record(row)

            del batch_df

        wb.close()
        gc.collect()
        logger.info(f"Transformed {total_rows} rows from XLSX")
