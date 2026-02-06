"""Base transformer class for data normalization."""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any, Optional

import polars as pl
import yaml

from ..utils.hashing import generate_source_row_id
from ..utils.normalizers import (
    extract_period_from_filename,
    normalize_cui,
    normalize_name,
    parse_date,
    parse_ron,
)


@dataclass
class TransformResult:
    """Result of a transformation operation."""

    df: pl.DataFrame
    table_name: str
    source_resource_url: str
    source_resource_id: str
    source_period: str
    row_count: int
    warnings: list[str] = field(default_factory=list)
    error_count: int = 0
    parse_errors: dict[str, int] = field(default_factory=dict)

    @property
    def is_ok(self) -> bool:
        """Check if transformation was successful with acceptable error rate."""
        if self.row_count == 0:
            return False
        error_rate = self.error_count / self.row_count
        return error_rate < 0.01  # Less than 1% errors


@dataclass
class ColumnMapping:
    """Configuration for a single column mapping."""

    canonical_name: str
    source_columns: list[str]
    column_type: str
    required: bool = False
    description: str = ""


class BaseTransformer(ABC):
    """Abstract base class for data transformers."""

    def __init__(self, config_path: Optional[Path] = None, config: Optional[dict] = None):
        """
        Initialize transformer.

        Args:
            config_path: Path to YAML config file
            config: Config dict (alternative to config_path)
        """
        if config is not None:
            self.config = config
        elif config_path is not None:
            self.config = self._load_config(config_path)
        else:
            raise ValueError("Either config_path or config must be provided")

        self.table_name = self.config["table_name"]
        self.column_mappings = self._parse_column_mappings()
        self.hash_fields = self.config.get("hash_fields", [])

    def _load_config(self, config_path: Path) -> dict:
        """Load YAML configuration file."""
        with open(config_path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f)

    def _parse_column_mappings(self) -> list[ColumnMapping]:
        """Parse column mappings from config."""
        mappings = []
        for canonical_name, mapping_config in self.config.get("column_mappings", {}).items():
            mappings.append(
                ColumnMapping(
                    canonical_name=canonical_name,
                    source_columns=mapping_config.get("source_columns", []),
                    column_type=mapping_config.get("type", "string"),
                    required=mapping_config.get("required", False),
                    description=mapping_config.get("description", ""),
                )
            )
        return mappings

    def _find_source_column(self, df: pl.DataFrame, mapping: ColumnMapping) -> Optional[str]:
        """Find the first matching source column in the dataframe."""
        df_columns = set(df.columns)
        for source_col in mapping.source_columns:
            if source_col in df_columns:
                return source_col
            # Try case-insensitive match
            for df_col in df_columns:
                if df_col.lower() == source_col.lower():
                    return df_col
        return None

    def map_columns(self, df: pl.DataFrame) -> tuple[pl.DataFrame, list[str]]:
        """
        Map source columns to canonical names.

        Returns:
            Tuple of (transformed DataFrame, list of warnings)
        """
        warnings = []
        rename_map = {}
        missing_required = []

        for mapping in self.column_mappings:
            source_col = self._find_source_column(df, mapping)
            if source_col:
                rename_map[source_col] = mapping.canonical_name
            elif mapping.required:
                missing_required.append(mapping.canonical_name)

        if missing_required:
            warnings.append(f"Missing required columns: {', '.join(missing_required)}")

        # Rename columns
        df = df.rename(rename_map)

        # Select only mapped columns (drop unmapped)
        canonical_cols = [m.canonical_name for m in self.column_mappings]
        available_cols = [c for c in canonical_cols if c in df.columns]
        df = df.select(available_cols)

        return df, warnings

    def normalize_column(
        self,
        series: pl.Series,
        column_type: str,
    ) -> tuple[pl.Series, int]:
        """
        Normalize a column based on its type.

        Returns:
            Tuple of (normalized series, error count)
        """
        error_count = 0

        if column_type == "cui":
            # Apply CUI normalization
            normalized = series.map_elements(
                normalize_cui,
                return_dtype=pl.Utf8,
            )
            return normalized, error_count

        elif column_type == "string":
            # Apply string normalization
            normalized = series.map_elements(
                normalize_name,
                return_dtype=pl.Utf8,
            )
            return normalized, error_count

        elif column_type == "money":
            # Apply monetary parsing
            def safe_parse_ron(v):
                try:
                    return parse_ron(v)
                except Exception:
                    return None

            normalized = series.map_elements(
                safe_parse_ron,
                return_dtype=pl.Float64,
            )
            error_count = normalized.null_count() - series.null_count()
            error_count = max(0, error_count)
            return normalized, error_count

        elif column_type == "date":
            # Apply date parsing
            def safe_parse_date(v):
                try:
                    result = parse_date(v)
                    return result
                except Exception:
                    return None

            normalized = series.map_elements(
                safe_parse_date,
                return_dtype=pl.Date,
            )
            error_count = normalized.null_count() - series.null_count()
            error_count = max(0, error_count)
            return normalized, error_count

        else:
            # Unknown type, return as-is
            return series, 0

    def normalize_columns(self, df: pl.DataFrame) -> tuple[pl.DataFrame, dict[str, int]]:
        """
        Apply type-specific normalization to all columns.

        Returns:
            Tuple of (normalized DataFrame, dict of column -> error count)
        """
        parse_errors = {}

        for mapping in self.column_mappings:
            if mapping.canonical_name in df.columns:
                series = df[mapping.canonical_name]
                normalized, errors = self.normalize_column(series, mapping.column_type)
                df = df.with_columns(normalized.alias(mapping.canonical_name))
                if errors > 0:
                    parse_errors[mapping.canonical_name] = errors

        return df, parse_errors

    def add_metadata_columns(
        self,
        df: pl.DataFrame,
        resource_id: str,
        resource_url: str,
        source_period: str,
    ) -> pl.DataFrame:
        """Add source tracking columns."""
        return df.with_columns([
            pl.lit(source_period).alias("source_period"),
            pl.lit(resource_url).alias("source_resource_url"),
        ])

    def add_row_ids(
        self,
        df: pl.DataFrame,
        resource_id: str,
    ) -> pl.DataFrame:
        """Add stable source_row_id to each row."""
        # Generate row IDs
        hash_fields = [f for f in self.hash_fields if f in df.columns]

        def compute_row_id(row: dict) -> str:
            return generate_source_row_id(resource_id, row, hash_fields)

        # Convert to dicts and compute IDs
        row_ids = []
        for row in df.iter_rows(named=True):
            row_ids.append(compute_row_id(row))

        return df.with_columns(pl.Series("source_row_id", row_ids))

    @abstractmethod
    def read_source(self, path: Path) -> pl.DataFrame:
        """Read raw source file into DataFrame. Must be implemented by subclasses."""
        pass

    def transform(
        self,
        path: Path,
        resource_id: str,
        resource_url: str,
        source_period: Optional[str] = None,
    ) -> TransformResult:
        """
        Full transformation pipeline.

        Args:
            path: Path to raw source file
            resource_id: CKAN resource ID
            resource_url: Source URL for provenance
            source_period: Optional period override (extracted from filename if not provided)

        Returns:
            TransformResult with transformed data and metadata
        """
        warnings = []

        # Extract period from filename if not provided
        if source_period is None:
            source_period = extract_period_from_filename(path.name) or "unknown"

        # Read source file
        df = self.read_source(path)
        initial_count = len(df)

        # Map columns
        df, map_warnings = self.map_columns(df)
        warnings.extend(map_warnings)

        # Normalize columns
        df, parse_errors = self.normalize_columns(df)
        total_errors = sum(parse_errors.values())

        # Add metadata columns
        df = self.add_metadata_columns(df, resource_id, resource_url, source_period)

        # Add row IDs
        df = self.add_row_ids(df, resource_id)

        return TransformResult(
            df=df,
            table_name=self.table_name,
            source_resource_url=resource_url,
            source_resource_id=resource_id,
            source_period=source_period,
            row_count=len(df),
            warnings=warnings,
            error_count=total_errors,
            parse_errors=parse_errors,
        )


def load_config(table_name: str) -> dict:
    """Load config for a table from the datasets directory."""
    # Path: source_data_gov_ro/transform/base.py -> source_data_gov_ro/ -> datasets/
    config_path = Path(__file__).parent.parent / "datasets" / f"{table_name}.yaml"
    if not config_path.exists():
        raise FileNotFoundError(f"Config not found: {config_path}")
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)
