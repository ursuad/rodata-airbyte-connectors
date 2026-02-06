"""Stream implementation for ONRC Legal Representatives."""

import logging
import sys
from pathlib import Path
from typing import Any, Mapping
import hashlib

sys.path.insert(0, str(Path(__file__).parent.parent.parent / "shared"))

from shared.base_stream import BaseDataGovRoStream
from shared.normalizers import normalize_cui, normalize_name

logger = logging.getLogger("airbyte")


class OnrcLegalRepsStream(BaseDataGovRoStream):
    """Stream for ONRC Legal Representatives (Reprezentanti Legali).

    Syncs legal representatives (directors, administrators) of Romanian companies.
    """

    table_name = "onrc_legal_reps"
    dataset_id = "af23b03b-2b08-4f07-90bf-414c007e1e86"

    COLUMN_MAPPINGS = {
        "NR_INMATRICULARE": "registration_number",
        "NR_REG_COM": "registration_number",
        "NUME_PRENUME": "rep_name",
        "NUME": "rep_name",
        "FUNCTIE": "role",
        "TIP_REPREZENTANT": "role",
        "REGULA_REPREZENTARE": "representation_rule",
    }

    def __init__(
        self,
        ckan_base_url: str = "https://data.gov.ro",
    ):
        super().__init__(ckan_base_url=ckan_base_url)

    def get_json_schema(self) -> Mapping[str, Any]:
        return {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "properties": {
                "source_row_id": {"type": "string"},
                "registration_number": {"type": ["string", "null"]},
                "rep_name": {"type": ["string", "null"]},
                "role": {"type": ["string", "null"]},
                "representation_rule": {"type": ["string", "null"]},
                "source_period": {"type": "string"},
                "source_resource_url": {"type": "string"},
            },
            "required": ["source_row_id"],
        }

    def get_transformer(self):
        return OnrcLegalRepsTransformer(self.COLUMN_MAPPINGS)

    def should_include_resource(self, resource: dict) -> bool:
        """Filter to only include OD_REPREZENTANTI_LEGALI files."""
        name = resource.get("name", "")
        return "REPREZENTANTI" in name.upper() or "LEGALI" in name.upper()


class OnrcLegalRepsTransformer:
    """Transformer for ONRC Legal Representatives data."""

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

        if "rep_name" in df.columns:
            df = df.with_columns(
                pl.col("rep_name").map_elements(normalize_name, return_dtype=pl.Utf8).alias("rep_name")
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
            fields = ["registration_number", "rep_name", "role"]
            values = [str(row.get(f, "") or "") for f in fields]
            return hashlib.sha256("|".join(values).encode()).hexdigest()[:16]

        hashes = [create_hash(row) for row in df.iter_rows(named=True)]
        return df.with_columns(pl.Series("source_row_id", hashes))
