"""Main source implementation for ONRC Legal Representatives connector."""

import logging
from pathlib import Path
from typing import Any, List, Mapping, Optional, Tuple

from airbyte_cdk.sources import AbstractSource
from airbyte_cdk.sources.streams import Stream

from .stream import OnrcLegalRepsStream

logger = logging.getLogger("airbyte")


class SourceOnrcLegalReps(AbstractSource):
    """Airbyte source connector for ONRC Legal Representatives from data.gov.ro.

    This connector syncs Romanian company legal representatives from ONRC
    (National Trade Register Office).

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
            dataset = client.get_dataset(OnrcLegalRepsStream.dataset_id)
            logger.info(f"Connection OK: {dataset.title}")
            return True, None
        except Exception as e:
            return False, str(e)

    def streams(self, config: Mapping[str, Any]) -> List[Stream]:
        base_url = config.get("ckan_base_url", "https://data.gov.ro")
        return [OnrcLegalRepsStream(ckan_base_url=base_url)]
