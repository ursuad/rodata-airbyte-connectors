"""Main source implementation for data.gov.ro CKAN connector."""

import logging
from pathlib import Path
from typing import Any, Mapping, Optional, Tuple, List

import yaml
from airbyte_cdk.sources import AbstractSource
from airbyte_cdk.sources.streams import Stream

from .streams import (
    SeapDirectPurchasesStream,
    SeapAwardedContractsStream,
    OnrcCompaniesStream,
    OnrcLegalRepsStream,
)

logger = logging.getLogger("airbyte")


class SourceDataGovRo(AbstractSource):
    """Airbyte source connector for data.gov.ro CKAN datasets."""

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
            from .ckan import CKANClient

            base_url = config.get("ckan_base_url", "https://data.gov.ro")
            client = CKANClient(base_url=base_url)

            # Test API is reachable by searching for a known dataset
            result = client.search_datasets("achizitii", rows=1)
            logger.info(f"Connection test successful. Found {result.count} datasets.")

            return True, None

        except Exception as e:
            logger.error(f"Connection test failed: {e}")
            return False, str(e)

    def streams(self, config: Mapping[str, Any]) -> List[Stream]:
        """
        Return list of streams based on configuration.

        Args:
            config: Connector configuration containing:
                - streams: List of stream names to sync
                - start_year: Year to start syncing from
                - quarters: List of quarters to sync (Q1, Q2, Q3, Q4)
                - ckan_base_url: Optional custom CKAN API URL

        Returns:
            List of Stream objects to sync
        """
        stream_classes = {
            "seap_direct_purchases": SeapDirectPurchasesStream,
            "seap_awarded_contracts": SeapAwardedContractsStream,
            "onrc_companies": OnrcCompaniesStream,
            "onrc_legal_reps": OnrcLegalRepsStream,
        }

        # Get configuration with defaults
        selected_streams = config.get("streams", ["seap_direct_purchases"])
        start_year = config.get("start_year", 2025)
        quarters = config.get("quarters", ["Q1", "Q2", "Q3", "Q4"])
        base_url = config.get("ckan_base_url", "https://data.gov.ro")

        logger.info(f"Configuring streams: {selected_streams}")
        logger.info(f"Start year: {start_year}, Quarters: {quarters}")

        streams = []
        for stream_name in selected_streams:
            if stream_name in stream_classes:
                stream_class = stream_classes[stream_name]
                stream = stream_class(
                    start_year=start_year,
                    quarters=quarters,
                    ckan_base_url=base_url,
                )
                streams.append(stream)
                logger.info(f"Added stream: {stream_name}")
            else:
                logger.warning(f"Unknown stream: {stream_name}")

        return streams
