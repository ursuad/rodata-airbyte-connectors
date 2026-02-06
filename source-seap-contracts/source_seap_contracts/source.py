"""Main source implementation for SEAP Awarded Contracts connector."""

import logging
from pathlib import Path
from typing import Any, List, Mapping, Optional, Tuple

from airbyte_cdk.sources import AbstractSource
from airbyte_cdk.sources.streams import Stream

from .stream import SeapContractsStream

logger = logging.getLogger("airbyte")


class SourceSeapContracts(AbstractSource):
    """Airbyte source connector for SEAP Awarded Contracts from data.gov.ro.

    This connector syncs Romanian government awarded contracts from SEAP
    (Electronic Public Procurement System).

    Data source: https://data.gov.ro
    """

    def spec_path(self) -> Path:
        return Path(__file__).parent / "spec.yaml"

    def check_connection(
        self, logger: logging.Logger, config: Mapping[str, Any]
    ) -> Tuple[bool, Optional[Any]]:
        try:
            import sys
            sys.path.insert(0, str(Path(__file__).parent.parent.parent / "shared"))
            from shared.ckan_client import CKANClient

            base_url = config.get("ckan_base_url", "https://data.gov.ro")
            client = CKANClient(base_url=base_url)
            dataset = client.get_dataset(SeapContractsStream.dataset_id)
            logger.info(f"Connection OK: {dataset.title}")
            return True, None
        except Exception as e:
            return False, str(e)

    def streams(self, config: Mapping[str, Any]) -> List[Stream]:
        start_year = config.get("start_year", 2025)
        end_year = config.get("end_year", 2025)
        quarters = config.get("quarters", ["Q1", "Q2", "Q3", "Q4"])
        base_url = config.get("ckan_base_url", "https://data.gov.ro")

        logger.info(f"Configuring SEAP Contracts stream: {start_year}-{end_year}")

        return [SeapContractsStream(
            start_year=start_year,
            end_year=end_year,
            quarters=quarters,
            ckan_base_url=base_url,
        )]
