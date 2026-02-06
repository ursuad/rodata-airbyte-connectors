"""Stream implementation for ONRC Companies."""

import logging
import sys
from pathlib import Path
from typing import Any, Mapping

sys.path.insert(0, str(Path(__file__).parent.parent.parent / "shared"))

from shared.base_stream import BaseDataGovRoStream
from shared.normalizers import normalize_cui, normalize_name, parse_date

logger = logging.getLogger("airbyte")


class OnrcCompaniesStream(BaseDataGovRoStream):
    """Stream for ONRC Companies (Registrul Comertului - Firme).

    Syncs Romanian registered companies from the National Trade Register Office.
    Contains company name, CUI, registration number, address, legal form, etc.
    """

    table_name = "onrc_companies"
    dataset_id = "af23b03b-2b08-4f07-90bf-414c007e1e86"

    COLUMN_MAPPINGS = {
        "CUI": "cui",
        "COD_FISCAL": "cui",
        "DENUMIRE": "company_name",
        "DENUMIRE_FIRMA": "company_name",
        "NR_INMATRICULARE": "registration_number",
        "NR_REG_COM": "registration_number",
        "JUDET": "county",
        "LOCALITATE": "locality",
        "ADRESA": "address",
        "FORMA_JURIDICA": "legal_form",
        "STARE": "status",
        "DATA_INREGISTRARE": "registration_date",
    }

    def __init__(
        self,
        ckan_base_url: str = "https://data.gov.ro",
        include_inactive: bool = True,
    ):
        super().__init__(ckan_base_url=ckan_base_url)
        self.include_inactive = include_inactive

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
                "legal_form": {"type": ["string", "null"]},
                "status": {"type": ["string", "null"]},
                "registration_date": {"type": ["string", "null"], "format": "date"},
                "source_period": {"type": "string"},
                "source_resource_url": {"type": "string"},
            },
            "required": ["source_row_id"],
        }

    def get_transformer(self):
        return OnrcCompaniesTransformer(self.COLUMN_MAPPINGS)

    def should_include_resource(self, resource: dict) -> bool:
        name = resource.get("name", "")
        return "OD_FIRME" in name.upper() or "FIRME" in name.upper()


class OnrcCompaniesTransformer:
    """Transformer for ONRC Companies data."""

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

        if "cui" in df.columns:
            df = df.with_columns(
                pl.col("cui").map_elements(normalize_cui, return_dtype=pl.Utf8).alias("cui")
            )

        if "company_name" in df.columns:
            df = df.with_columns(
                pl.col("company_name").map_elements(normalize_name, return_dtype=pl.Utf8).alias("company_name")
            )

        if "registration_date" in df.columns:
            df = df.with_columns(
                pl.col("registration_date").map_elements(
                    lambda x: parse_date(x).isoformat() if parse_date(x) else None,
                    return_dtype=pl.Utf8
                ).alias("registration_date")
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
        import hashlib

        def create_hash(row):
            fields = ["cui", "company_name", "registration_number"]
            values = [str(row.get(f, "") or "") for f in fields]
            return hashlib.sha256("|".join(values).encode()).hexdigest()[:16]

        hashes = [create_hash(row) for row in df.iter_rows(named=True)]
        return df.with_columns(pl.Series("source_row_id", hashes))
