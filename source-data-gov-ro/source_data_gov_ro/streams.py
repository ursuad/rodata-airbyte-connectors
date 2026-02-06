"""Stream implementations for data.gov.ro CKAN connector."""

import logging
import re
import tempfile
from abc import abstractmethod
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional

import requests
from airbyte_cdk.sources.streams import Stream

logger = logging.getLogger("airbyte")


class BaseDataGovRoStream(Stream):
    """Base stream class for data.gov.ro datasets."""

    # Subclasses must set these
    primary_key = "source_row_id"
    dataset_id: str = ""
    table_name: str = ""

    def __init__(
        self,
        start_year: int = 2025,
        quarters: list[str] = None,
        ckan_base_url: str = "https://data.gov.ro/api/3/action",
    ):
        super().__init__()
        self.start_year = start_year
        self.quarters = quarters or ["Q1", "Q2", "Q3", "Q4"]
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
        """Check if this resource should be included based on filters."""
        return True

    def download_file(self, url: str, dest_path: Path, timeout: int = 120) -> bool:
        """Download a file from URL to destination path."""
        try:
            logger.info(f"Downloading: {url}")
            response = requests.get(url, stream=True, timeout=timeout)
            response.raise_for_status()

            with open(dest_path, "wb") as f:
                for chunk in response.iter_content(chunk_size=8192):
                    if chunk:
                        f.write(chunk)

            logger.info(f"Downloaded {dest_path.stat().st_size} bytes")
            return True
        except Exception as e:
            logger.error(f"Download failed: {e}")
            return False

    def serialize_record(self, row: dict) -> dict:
        """Convert a Polars row to a JSON-serializable dict."""
        serialized = {}
        for key, value in row.items():
            if isinstance(value, date):
                # Convert date to ISO 8601 string
                serialized[key] = value.isoformat()
            elif isinstance(value, datetime):
                # Convert datetime to ISO 8601 string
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
        from .ckan import CKANClient
        from .utils.io import iter_xlsx_rows
        from .utils.normalizers import extract_period_from_filename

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

    def _stream_xlsx_records(
        self,
        file_path: Path,
        resource,
        transformer,
    ) -> Iterable[Mapping[str, Any]]:
        """
        Stream XLSX records using a memory-efficient approach.

        Strategy for large files (>100MB):
        1. Try ssconvert (gnumeric) to convert XLSX→CSV
        2. Try xlsx2csv Python library if available
        3. Fall back to openpyxl read-only streaming mode

        For very large XLSX files (600MB+), converting to CSV first is much
        more memory-efficient as CSV can be read in streaming chunks.
        """
        from .utils.normalizers import extract_period_from_filename
        import subprocess
        import os
        import gc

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
                    timeout=600,  # 10 min timeout for large files
                )
                if result.returncode == 0 and csv_path.exists():
                    logger.info(f"Converted XLSX to CSV via ssconvert: {csv_path}")
                    gc.collect()
                    yield from self._process_csv_in_chunks(
                        csv_path, resource, transformer, source_period
                    )
                    return
            except (FileNotFoundError, subprocess.TimeoutExpired) as e:
                logger.info(f"ssconvert not available or failed: {e}")

            # Try xlsx2csv if available
            try:
                from xlsx2csv import Xlsx2csv
                logger.info("Converting XLSX to CSV via xlsx2csv...")
                Xlsx2csv(str(file_path), outputencoding="utf-8").convert(str(csv_path))
                if csv_path.exists():
                    logger.info(f"Converted XLSX to CSV via xlsx2csv: {csv_path}")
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
        logger.info(f"Using openpyxl streaming mode for {file_size_mb:.1f} MB file")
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
        """
        Process CSV file in memory-efficient chunks.

        Uses Polars streaming/lazy evaluation to handle large CSV files
        without loading the entire file into memory.
        """
        import polars as pl
        import gc

        # Smaller batch size for large files
        batch_size = 10000
        gc_interval = 10

        total_rows = 0
        batch_num = 0

        try:
            # Use Polars scan_csv for lazy evaluation (memory-efficient)
            # This doesn't load the full file into memory
            logger.info(f"Scanning CSV file: {csv_path}")

            # First, get total row count efficiently
            total_count = pl.scan_csv(csv_path, ignore_errors=True).select(pl.len()).collect().item()
            logger.info(f"CSV has {total_count} rows, processing in batches of {batch_size}")

            # Process in batches using slice on lazy frame
            for start in range(0, total_count, batch_size):
                batch_num += 1

                # Read just this slice
                batch_df = pl.scan_csv(
                    csv_path,
                    ignore_errors=True,
                    infer_schema_length=10000,
                ).slice(start, batch_size).collect()

                # Map columns
                batch_df, map_warnings = transformer.map_columns(batch_df)
                for warning in map_warnings:
                    if batch_num == 1:
                        logger.warning(f"Transform warning: {warning}")

                # Normalize columns
                batch_df, _ = transformer.normalize_columns(batch_df)

                # Add metadata columns
                batch_df = transformer.add_metadata_columns(
                    batch_df, resource.id, resource.url, source_period
                )

                # Add row IDs
                batch_df = transformer.add_row_ids(batch_df, resource.id)

                total_rows += len(batch_df)

                if batch_num % 10 == 0:
                    logger.info(f"Processed batch {batch_num}: {total_rows}/{total_count} rows")

                # Yield serialized records
                for row in batch_df.iter_rows(named=True):
                    yield self.serialize_record(row)

                # Cleanup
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
        """
        Stream XLSX records using openpyxl in read-only mode.

        Memory optimization for large files (600MB+):
        - Uses smaller batch sizes (2000 rows) to limit peak memory
        - Forces garbage collection between batches
        - Yields records immediately to allow downstream processing
        """
        from openpyxl import load_workbook
        from datetime import datetime as dt, date as d
        import polars as pl
        import gc

        # Smaller batch size for large files to reduce memory pressure
        # 2000 rows x ~100 columns x ~50 bytes = ~10MB per batch
        batch_size = 2000
        gc_interval = 5  # Force GC every N batches

        # Open workbook in read-only mode (streams from disk)
        logger.info(f"Opening XLSX in streaming mode: {file_path}")
        wb = load_workbook(file_path, read_only=True, data_only=True)
        ws = wb.active

        rows_iter = ws.iter_rows(values_only=True)

        # Get headers
        headers = next(rows_iter, None)
        if headers is None:
            wb.close()
            return

        # Clean headers
        headers = [str(h).strip() if h else f"col_{i}" for i, h in enumerate(headers)]
        logger.info(f"Found {len(headers)} columns, using batch_size={batch_size}")

        total_rows = 0
        batch = []
        batch_num = 0

        for row in rows_iter:
            # Convert row to dict - only include non-empty values
            row_dict = {}
            for i, value in enumerate(row):
                if i < len(headers):
                    row_dict[headers[i]] = value

            batch.append(row_dict)

            if len(batch) >= batch_size:
                batch_num += 1

                # Process batch
                batch_df = pl.DataFrame(batch)
                batch = []  # Clear immediately to free memory

                batch_df, _ = transformer.map_columns(batch_df)
                batch_df, _ = transformer.normalize_columns(batch_df)
                batch_df = transformer.add_metadata_columns(
                    batch_df, resource.id, resource.url, source_period
                )
                batch_df = transformer.add_row_ids(batch_df, resource.id)

                total_rows += len(batch_df)

                # Log progress periodically
                if batch_num % 10 == 0:
                    logger.info(f"Processed batch {batch_num}: {total_rows} rows")

                # Yield serialized records
                for row in batch_df.iter_rows(named=True):
                    yield self.serialize_record(row)

                # Explicit cleanup to help with large files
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
        logger.info(f"Transformed {total_rows} rows from XLSX (streaming mode)")


class SeapDirectPurchasesStream(BaseDataGovRoStream):
    """Stream for SEAP direct purchases (Achizitii Directe)."""

    table_name = "seap_direct_purchases"
    dataset_id = "e0cf7ffc-1fa0-4ffb-a82f-c83981d81f21"  # SEAP 2025

    def get_json_schema(self) -> Mapping[str, Any]:
        return {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "properties": {
                "source_row_id": {"type": "string"},
                "buyer_cui": {"type": ["string", "null"]},
                "buyer_name": {"type": ["string", "null"]},
                "supplier_cui": {"type": ["string", "null"]},
                "supplier_name": {"type": ["string", "null"]},
                "amount_ron": {"type": ["number", "null"]},
                "purchase_date": {"type": ["string", "null"], "format": "date"},
                "cpv_code": {"type": ["string", "null"]},
                "cpv_description": {"type": ["string", "null"]},
                "description": {"type": ["string", "null"]},
                "contract_type": {"type": ["string", "null"]},
                "eu_funded": {"type": ["string", "null"]},
                "purchase_number": {"type": ["string", "null"]},
                "source_period": {"type": "string"},
                "source_resource_url": {"type": "string"},
            },
            "required": ["source_row_id"],
        }

    def get_transformer(self):
        from .transform.seap import SeapDirectPurchasesTransformer
        return SeapDirectPurchasesTransformer()

    def should_include_resource(self, resource: dict) -> bool:
        """Filter to only include direct purchase XLSX files."""
        name = resource.get("name", "")
        format_ = resource.get("format", "")
        url = resource.get("url", "")

        # Must be XLSX (check format OR URL extension)
        is_xlsx = (
            format_.upper() == "XLSX" or
            format_.upper() == "XLS" or
            url.lower().endswith(".xlsx") or
            url.lower().endswith(".xls")
        )
        if not is_xlsx:
            return False

        # Must match direct purchases pattern (Achiziții directe)
        # Support both "Achizitii" and "Achiziții" (with diacritics)
        pattern = r"Achizi.{1,3}i\s+directe.*T\s*(1|I{1,3}|IV)"
        if not re.search(pattern, name, re.IGNORECASE):
            return False

        # Check quarter filter
        quarter_match = re.search(r"T\s*(1|I{1,3}|IV)", name, re.IGNORECASE)
        if quarter_match:
            quarter_raw = quarter_match.group(1).upper()
            quarter_map = {"1": "Q1", "I": "Q1", "II": "Q2", "III": "Q3", "IV": "Q4"}
            quarter = quarter_map.get(quarter_raw, "Q1")
            if quarter not in self.quarters:
                return False

        return True


class SeapAwardedContractsStream(BaseDataGovRoStream):
    """Stream for SEAP awarded contracts (Contracte Atribuite)."""

    table_name = "seap_awarded_contracts"
    dataset_id = "e0cf7ffc-1fa0-4ffb-a82f-c83981d81f21"  # SEAP 2025

    def get_json_schema(self) -> Mapping[str, Any]:
        return {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "properties": {
                "source_row_id": {"type": "string"},
                "buyer_cui": {"type": ["string", "null"]},
                "buyer_name": {"type": ["string", "null"]},
                "supplier_cui": {"type": ["string", "null"]},
                "supplier_name": {"type": ["string", "null"]},
                "contract_value_ron": {"type": ["number", "null"]},
                "award_date": {"type": ["string", "null"], "format": "date"},
                "cpv_code": {"type": ["string", "null"]},
                "cpv_description": {"type": ["string", "null"]},
                "contract_number": {"type": ["string", "null"]},
                "procedure_type": {"type": ["string", "null"]},
                "source_period": {"type": "string"},
                "source_resource_url": {"type": "string"},
            },
            "required": ["source_row_id"],
        }

    def get_transformer(self):
        from .transform.seap import SeapAwardedContractsTransformer
        return SeapAwardedContractsTransformer()

    def should_include_resource(self, resource: dict) -> bool:
        """Filter to only include awarded contracts XLSX files."""
        name = resource.get("name", "")
        format_ = resource.get("format", "")
        url = resource.get("url", "")

        # Must be XLSX (check format OR URL extension)
        is_xlsx = (
            format_.upper() == "XLSX" or
            format_.upper() == "XLS" or
            url.lower().endswith(".xlsx") or
            url.lower().endswith(".xls")
        )
        if not is_xlsx:
            return False

        # Must match contracts pattern (not direct purchases)
        pattern = r"Contract.*T\s*(1|I{1,3}|IV)"
        if not re.search(pattern, name, re.IGNORECASE):
            return False

        # Check quarter filter
        quarter_match = re.search(r"T\s*(1|I{1,3}|IV)", name, re.IGNORECASE)
        if quarter_match:
            quarter_raw = quarter_match.group(1).upper()
            quarter_map = {"1": "Q1", "I": "Q1", "II": "Q2", "III": "Q3", "IV": "Q4"}
            quarter = quarter_map.get(quarter_raw, "Q1")
            if quarter not in self.quarters:
                return False

        return True


class OnrcCompaniesStream(BaseDataGovRoStream):
    """Stream for ONRC companies (Registrul Comertului - Firme)."""

    table_name = "onrc_companies"
    dataset_id = "af23b03b-2b08-4f07-90bf-414c007e1e86"

    def get_json_schema(self) -> Mapping[str, Any]:
        return {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "properties": {
                "source_row_id": {"type": "string"},
                "cui": {"type": ["string", "null"]},
                "company_name": {"type": ["string", "null"]},
                "registration_number": {"type": ["string", "null"]},
                "county": {"type": ["string", "null"]},
                "locality": {"type": ["string", "null"]},
                "address": {"type": ["string", "null"]},
                "registration_date": {"type": ["string", "null"], "format": "date"},
                "status": {"type": ["string", "null"]},
                "source_period": {"type": "string"},
                "source_resource_url": {"type": "string"},
            },
            "required": ["source_row_id"],
        }

    def get_transformer(self):
        from .transform.onrc import OnrcCompaniesTransformer
        return OnrcCompaniesTransformer()

    def should_include_resource(self, resource: dict) -> bool:
        """Filter to only include OD_FIRME.CSV."""
        name = resource.get("name", "")
        return "OD_FIRME" in name.upper() or "FIRME" in name.upper()


class OnrcLegalRepsStream(BaseDataGovRoStream):
    """Stream for ONRC legal representatives (Reprezentanti Legali)."""

    table_name = "onrc_legal_reps"
    dataset_id = "af23b03b-2b08-4f07-90bf-414c007e1e86"

    def get_json_schema(self) -> Mapping[str, Any]:
        return {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "properties": {
                "source_row_id": {"type": "string"},
                "registration_number": {"type": ["string", "null"]},
                "rep_name": {"type": ["string", "null"]},
                "role": {"type": ["string", "null"]},
                "source_period": {"type": "string"},
                "source_resource_url": {"type": "string"},
            },
            "required": ["source_row_id"],
        }

    def get_transformer(self):
        from .transform.onrc import OnrcLegalRepsTransformer
        return OnrcLegalRepsTransformer()

    def should_include_resource(self, resource: dict) -> bool:
        """Filter to only include OD_REPREZENTANTI_LEGALI.CSV."""
        name = resource.get("name", "")
        return "REPREZENTANTI" in name.upper() or "LEGALI" in name.upper()
