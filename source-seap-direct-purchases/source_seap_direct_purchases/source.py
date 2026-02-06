"""Main source implementation for SEAP Direct Purchases connector."""

import logging
from pathlib import Path
from typing import Any, List, Mapping, Optional, Tuple

from airbyte_cdk.sources import AbstractSource
from airbyte_cdk.sources.streams import Stream

from .stream import SeapDirectPurchasesStream

logger = logging.getLogger("airbyte")


class SourceSeapDirectPurchases(AbstractSource):
    """Airbyte source connector for SEAP Direct Purchases from data.gov.ro.

    This connector syncs Romanian government direct purchases (achizitii directe)
    from the SEAP (Electronic Public Procurement System) dataset.

    Data source: https://data.gov.ro
    Dataset: Achizitii publice SEAP
    """

    def spec_path(self) -> Path:
        """Return path to spec.yaml."""
        return Path(__file__).parent / "spec.yaml"

    def check_connection(
        self, logger: logging.Logger, config: Mapping[str, Any]
    ) -> Tuple[bool, Optional[Any]]:
        """
        Test connection to data.gov.ro CKAN API.

        Args:
            logger: Airbyte logger
            config: Connector configuration

        Returns:
            Tuple of (success, error_message)
        """
        try:
            # Import here to avoid circular imports
            import sys
            sys.path.insert(0, str(Path(__file__).parent.parent.parent / "shared"))
            from shared.ckan_client import CKANClient

            base_url = config.get("ckan_base_url", "https://data.gov.ro")
            client = CKANClient(base_url=base_url)

            # Test by fetching the SEAP dataset
            dataset = client.get_dataset(SeapDirectPurchasesStream.dataset_id)
            logger.info(
                f"Connection test successful. Dataset: {dataset.title}, "
                f"Resources: {len(dataset.resources)}"
            )

            return True, None

        except Exception as e:
            logger.error(f"Connection test failed: {e}")
            return False, str(e)

    def streams(self, config: Mapping[str, Any]) -> List[Stream]:
        """
        Return list of streams based on configuration.

        Args:
            config: Connector configuration containing:
                - start_year: Year to start syncing from
                - end_year: Year to sync until
                - quarters: List of quarters to sync (Q1, Q2, Q3, Q4)
                - ckan_base_url: Optional custom CKAN API URL

        Returns:
            List containing the SeapDirectPurchasesStream
        """
        start_year = config.get("start_year", 2025)
        end_year = config.get("end_year", 2025)
        quarters = config.get("quarters", ["Q1", "Q2", "Q3", "Q4"])
        base_url = config.get("ckan_base_url", "https://data.gov.ro")

        logger.info(f"Configuring SEAP Direct Purchases stream")
        logger.info(f"Years: {start_year}-{end_year}, Quarters: {quarters}")

        stream = SeapDirectPurchasesStream(
            start_year=start_year,
            end_year=end_year,
            quarters=quarters,
            ckan_base_url=base_url,
        )

        return [stream]
