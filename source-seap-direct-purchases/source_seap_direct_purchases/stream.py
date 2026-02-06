"""Stream implementation for SEAP Direct Purchases."""

import logging
import re
import sys
from pathlib import Path
from typing import Any, Mapping

# Add shared module to path
sys.path.insert(0, str(Path(__file__).parent.parent.parent / "shared"))

from shared.base_stream import BaseDataGovRoStream
from shared.normalizers import normalize_cui, normalize_name, parse_money, parse_date

logger = logging.getLogger("airbyte")


class SeapDirectPurchasesStream(BaseDataGovRoStream):
    """Stream for SEAP direct purchases (Achizitii Directe).

    Syncs Romanian government direct purchases from SEAP (Electronic Public
    Procurement System). Direct purchases are small-value procurements that
    don't require a formal tender process.

    Dataset: https://data.gov.ro/dataset/achizitii-publice-2025
    """

    table_name = "seap_direct_purchases"
    dataset_id = "e0cf7ffc-1fa0-4ffb-a82f-c83981d81f21"  # SEAP 2025

    # Column mappings from source to canonical names
    COLUMN_MAPPINGS = {
        # Buyer columns
        "Autoritate contractanta": "buyer_name",
        "Autoritate Contractanta": "buyer_name",
        "CUI autoritate contractanta": "buyer_cui",
        "CUI Autoritate Contractanta": "buyer_cui",
        "CIF autoritate contractanta": "buyer_cui",
        # Supplier columns
        "Operator economic castigator": "supplier_name",
        "Castigator": "supplier_name",
        "Furnizor": "supplier_name",
        "CUI castigator": "supplier_cui",
        "CUI Castigator": "supplier_cui",
        "CIF castigator": "supplier_cui",
        # Purchase details
        "Data publicare": "purchase_date",
        "Data Publicare": "purchase_date",
        "Valoare": "amount_ron",
        "Valoare estimata": "amount_ron",
        "Valoare RON": "amount_ron",
        "Cod CPV": "cpv_code",
        "CPV": "cpv_code",
        "Denumire CPV": "cpv_description",
        "Descriere": "description",
        "Tip achizitie": "contract_type",
        "Tip Achizitie": "contract_type",
        "Fonduri UE": "eu_funded",
        "Numar anunt": "purchase_number",
    }

    def __init__(
        self,
        start_year: int = 2025,
        end_year: int = 2025,
        quarters: list[str] = None,
        ckan_base_url: str = "https://data.gov.ro",
    ):
        super().__init__(ckan_base_url=ckan_base_url)
        self.start_year = start_year
        self.end_year = end_year
        self.quarters = quarters or ["Q1", "Q2", "Q3", "Q4"]

    def get_json_schema(self) -> Mapping[str, Any]:
        """Return JSON schema for this stream."""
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
        """Return transformer instance for this stream."""
        return SeapDirectPurchasesTransformer(self.COLUMN_MAPPINGS)

    def should_include_resource(self, resource: dict) -> bool:
        """Filter to only include direct purchase XLSX files."""
        name = resource.get("name", "")
        format_ = resource.get("format", "")
        url = resource.get("url", "")

        # Must be XLSX/XLS
        is_xlsx = (
            format_.upper() in ("XLSX", "XLS") or
            url.lower().endswith(".xlsx") or
            url.lower().endswith(".xls")
        )
        if not is_xlsx:
            return False

        # Must match direct purchases pattern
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
                logger.info(f"Skipping {name}: quarter {quarter} not in {self.quarters}")
                return False

        return True


class SeapDirectPurchasesTransformer:
    """Transformer for SEAP direct purchases data."""

    def __init__(self, column_mappings: dict):
        self.column_mappings = column_mappings

    def map_columns(self, df):
        """Map source columns to canonical names."""
        import polars as pl

        warnings = []
        mapped = {}

        for source_col in df.columns:
            canonical = self.column_mappings.get(source_col)
            if canonical:
                mapped[source_col] = canonical
            else:
                # Keep original column name if no mapping
                mapped[source_col] = source_col

        # Rename columns
        df = df.rename(mapped)

        # Check for missing required columns
        required = ["buyer_cui", "supplier_cui", "amount_ron"]
        for col in required:
            if col not in df.columns:
                warnings.append(f"Missing column: {col}")

        return df, warnings

    def normalize_columns(self, df):
        """Normalize column values."""
        import polars as pl

        warnings = []

        # Normalize CUI columns
        if "buyer_cui" in df.columns:
            df = df.with_columns(
                pl.col("buyer_cui").map_elements(
                    normalize_cui, return_dtype=pl.Utf8
                ).alias("buyer_cui")
            )

        if "supplier_cui" in df.columns:
            df = df.with_columns(
                pl.col("supplier_cui").map_elements(
                    normalize_cui, return_dtype=pl.Utf8
                ).alias("supplier_cui")
            )

        # Normalize names
        if "buyer_name" in df.columns:
            df = df.with_columns(
                pl.col("buyer_name").map_elements(
                    normalize_name, return_dtype=pl.Utf8
                ).alias("buyer_name")
            )

        if "supplier_name" in df.columns:
            df = df.with_columns(
                pl.col("supplier_name").map_elements(
                    normalize_name, return_dtype=pl.Utf8
                ).alias("supplier_name")
            )

        # Parse monetary amounts
        if "amount_ron" in df.columns:
            df = df.with_columns(
                pl.col("amount_ron").map_elements(
                    parse_money, return_dtype=pl.Float64
                ).alias("amount_ron")
            )

        # Parse dates
        if "purchase_date" in df.columns:
            df = df.with_columns(
                pl.col("purchase_date").map_elements(
                    lambda x: parse_date(x).isoformat() if parse_date(x) else None,
                    return_dtype=pl.Utf8
                ).alias("purchase_date")
            )

        return df, warnings

    def add_metadata_columns(self, df, resource_id: str, resource_url: str, source_period: str):
        """Add metadata columns to dataframe."""
        import polars as pl

        return df.with_columns([
            pl.lit(source_period).alias("source_period"),
            pl.lit(resource_url).alias("source_resource_url"),
        ])

    def add_row_ids(self, df, resource_id: str):
        """Add unique row IDs for deduplication."""
        import polars as pl
        import hashlib

        # Create row hash from key fields
        def create_hash(row):
            fields = ["buyer_cui", "supplier_cui", "amount_ron", "purchase_date"]
            values = []
            for f in fields:
                v = row.get(f, "")
                values.append(str(v) if v is not None else "")
            combined = "|".join(values)
            return hashlib.sha256(combined.encode()).hexdigest()[:16]

        # Apply hash to each row
        hashes = [create_hash(row) for row in df.iter_rows(named=True)]

        return df.with_columns(
            pl.Series("source_row_id", hashes)
        )
