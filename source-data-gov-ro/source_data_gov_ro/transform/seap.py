"""SEAP (Public Procurement) data transformers."""

from pathlib import Path
from typing import Optional

import polars as pl

from .base import BaseTransformer, load_config
from ..utils.io import read_xlsx


class SeapDirectPurchasesTransformer(BaseTransformer):
    """Transformer for SEAP direct purchases (achizitii directe)."""

    def __init__(self, config: Optional[dict] = None):
        """Initialize with config."""
        if config is None:
            config = load_config("seap_direct_purchases")
        super().__init__(config=config)

    def read_source(self, path: Path) -> pl.DataFrame:
        """Read XLSX source file."""
        return read_xlsx(path)


class SeapAwardedContractsTransformer(BaseTransformer):
    """Transformer for SEAP awarded contracts (contracte atribuite)."""

    def __init__(self, config: Optional[dict] = None):
        """Initialize with config."""
        if config is None:
            config = load_config("seap_awarded_contracts")
        super().__init__(config=config)

    def read_source(self, path: Path) -> pl.DataFrame:
        """Read XLSX source file."""
        return read_xlsx(path)


def get_transformer_for_table(table_name: str) -> BaseTransformer:
    """Get the appropriate transformer for a table name."""
    transformers = {
        "seap_direct_purchases": SeapDirectPurchasesTransformer,
        "seap_awarded_contracts": SeapAwardedContractsTransformer,
    }

    transformer_class = transformers.get(table_name)
    if transformer_class is None:
        raise ValueError(f"No transformer for table: {table_name}")

    return transformer_class()
