"""ONRC (Company Registry) data transformers."""

from datetime import date
from pathlib import Path
from typing import Optional

import polars as pl

from .base import BaseTransformer, TransformResult, load_config
from ..utils.io import read_csv_auto


class OnrcCompaniesTransformer(BaseTransformer):
    """Transformer for ONRC companies (OD_FIRME)."""

    def __init__(self, config: Optional[dict] = None):
        """Initialize with config."""
        if config is None:
            config = load_config("onrc_companies")
        super().__init__(config=config)
        # Get CSV options from config
        self.csv_options = config.get("csv_options", {})

    def read_source(self, path: Path) -> pl.DataFrame:
        """Read CSV source file with encoding detection."""
        separator = self.csv_options.get("separator")
        encoding = self.csv_options.get("encoding")
        # quote_char can be None in YAML to disable quoting
        quote_char = self.csv_options.get("quote_char", '"')
        return read_csv_auto(path, separator=separator, encoding=encoding, quote_char=quote_char)

    def transform(
        self,
        path: Path,
        resource_id: str,
        resource_url: str,
        source_period: Optional[str] = None,
        snapshot_date: Optional[date] = None,
    ) -> TransformResult:
        """
        Transform ONRC companies data.

        Args:
            path: Path to raw CSV file
            resource_id: CKAN resource ID
            resource_url: Source URL
            source_period: Optional period override
            snapshot_date: Date of the data snapshot (from metadata)

        Returns:
            TransformResult
        """
        # Use base transform
        result = super().transform(path, resource_id, resource_url, source_period)

        # Add snapshot_date if provided
        if snapshot_date:
            result.df = result.df.with_columns(
                pl.lit(snapshot_date).alias("snapshot_date")
            )

        return result


class OnrcLegalRepsTransformer(BaseTransformer):
    """Transformer for ONRC legal representatives (OD_REPREZENTANTI_LEGALI)."""

    def __init__(self, config: Optional[dict] = None):
        """Initialize with config."""
        if config is None:
            config = load_config("onrc_legal_reps")
        super().__init__(config=config)
        # Get CSV options from config
        self.csv_options = config.get("csv_options", {})

    def read_source(self, path: Path) -> pl.DataFrame:
        """Read CSV source file with encoding detection."""
        separator = self.csv_options.get("separator")
        encoding = self.csv_options.get("encoding")
        # quote_char can be None in YAML to disable quoting
        quote_char = self.csv_options.get("quote_char", '"')
        return read_csv_auto(path, separator=separator, encoding=encoding, quote_char=quote_char)

    def transform(
        self,
        path: Path,
        resource_id: str,
        resource_url: str,
        source_period: Optional[str] = None,
        snapshot_date: Optional[date] = None,
    ) -> TransformResult:
        """
        Transform ONRC legal representatives data.

        Args:
            path: Path to raw CSV file
            resource_id: CKAN resource ID
            resource_url: Source URL
            source_period: Optional period override
            snapshot_date: Date of the data snapshot

        Returns:
            TransformResult
        """
        # Use base transform
        result = super().transform(path, resource_id, resource_url, source_period)

        # Add snapshot_date if provided
        if snapshot_date:
            result.df = result.df.with_columns(
                pl.lit(snapshot_date).alias("snapshot_date")
            )

        return result


def get_transformer_for_table(table_name: str) -> BaseTransformer:
    """Get the appropriate transformer for a table name."""
    transformers = {
        "onrc_companies": OnrcCompaniesTransformer,
        "onrc_legal_reps": OnrcLegalRepsTransformer,
    }

    transformer_class = transformers.get(table_name)
    if transformer_class is None:
        raise ValueError(f"No transformer for table: {table_name}")

    return transformer_class()
