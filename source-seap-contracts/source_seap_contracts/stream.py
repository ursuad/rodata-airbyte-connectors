"""Stream implementation for SEAP Awarded Contracts."""

import logging
import re
import sys
from pathlib import Path
from typing import Any, Mapping
import hashlib

sys.path.insert(0, str(Path(__file__).parent.parent.parent / "shared"))

from shared.base_stream import BaseDataGovRoStream
from shared.normalizers import normalize_cui, normalize_name, parse_money, parse_date

logger = logging.getLogger("airbyte")


class SeapContractsStream(BaseDataGovRoStream):
    """Stream for SEAP Awarded Contracts (Contracte Atribuite).

    Syncs Romanian government awarded contracts from SEAP.
    """

    table_name = "seap_awarded_contracts"
    dataset_id = "e0cf7ffc-1fa0-4ffb-a82f-c83981d81f21"  # SEAP 2025

    COLUMN_MAPPINGS = {
        "Autoritate contractanta": "buyer_name",
        "Autoritate Contractanta": "buyer_name",
        "CUI autoritate contractanta": "buyer_cui",
        "CUI Autoritate Contractanta": "buyer_cui",
        "Castigator": "supplier_name",
        "Operator economic castigator": "supplier_name",
        "CUI castigator": "supplier_cui",
        "CUI Castigator": "supplier_cui",
        "Data atribuire": "award_date",
        "Data Atribuire": "award_date",
        "Valoare contract": "contract_value_ron",
        "Valoare Contract": "contract_value_ron",
        "Valoare": "contract_value_ron",
        "Cod CPV": "cpv_code",
        "CPV": "cpv_code",
        "Denumire CPV": "cpv_description",
        "Numar contract": "contract_number",
        "Tip procedura": "procedure_type",
        "Tip Procedura": "procedure_type",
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
        return SeapContractsTransformer(self.COLUMN_MAPPINGS)

    def should_include_resource(self, resource: dict) -> bool:
        """Filter to only include awarded contracts XLSX files."""
        name = resource.get("name", "")
        format_ = resource.get("format", "")
        url = resource.get("url", "")

        is_xlsx = (
            format_.upper() in ("XLSX", "XLS") or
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


class SeapContractsTransformer:
    """Transformer for SEAP Awarded Contracts data."""

    def __init__(self, column_mappings: dict):
        self.column_mappings = column_mappings

    def map_columns(self, df):
        import polars as pl
        warnings = []
        mapped = {c: self.column_mappings.get(c, c) for c in df.columns}
        return df.rename(mapped), warnings

    def normalize_columns(self, df):
        import polars as pl
        warnings = []

        if "buyer_cui" in df.columns:
            df = df.with_columns(
                pl.col("buyer_cui").map_elements(normalize_cui, return_dtype=pl.Utf8).alias("buyer_cui")
            )
        if "supplier_cui" in df.columns:
            df = df.with_columns(
                pl.col("supplier_cui").map_elements(normalize_cui, return_dtype=pl.Utf8).alias("supplier_cui")
            )
        if "buyer_name" in df.columns:
            df = df.with_columns(
                pl.col("buyer_name").map_elements(normalize_name, return_dtype=pl.Utf8).alias("buyer_name")
            )
        if "supplier_name" in df.columns:
            df = df.with_columns(
                pl.col("supplier_name").map_elements(normalize_name, return_dtype=pl.Utf8).alias("supplier_name")
            )
        if "contract_value_ron" in df.columns:
            df = df.with_columns(
                pl.col("contract_value_ron").map_elements(parse_money, return_dtype=pl.Float64).alias("contract_value_ron")
            )
        if "award_date" in df.columns:
            df = df.with_columns(
                pl.col("award_date").map_elements(
                    lambda x: parse_date(x).isoformat() if parse_date(x) else None,
                    return_dtype=pl.Utf8
                ).alias("award_date")
            )
        return df, warnings

    def add_metadata_columns(self, df, resource_id: str, resource_url: str, source_period: str):
        import polars as pl
        return df.with_columns([
            pl.lit(source_period).alias("source_period"),
            pl.lit(resource_url).alias("source_resource_url"),
        ])

    def add_row_ids(self, df, resource_id: str):
        import polars as pl

        def create_hash(row):
            fields = ["buyer_cui", "supplier_cui", "contract_value_ron", "award_date", "contract_number"]
            values = [str(row.get(f, "") or "") for f in fields]
            return hashlib.sha256("|".join(values).encode()).hexdigest()[:16]

        hashes = [create_hash(row) for row in df.iter_rows(named=True)]
        return df.with_columns(pl.Series("source_row_id", hashes))
