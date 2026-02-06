"""CKAN API client for data.gov.ro."""

from typing import Optional

import requests
from rich.console import Console

from .models import CKANDataset, CKANError, CKANResource, CKANSearchResult
from ..config import get_settings
from ..config.constants import CKAN_API_VERSION, CKAN_BASE_URL

console = Console()


class CKANClient:
    """Client for interacting with CKAN API."""

    def __init__(
        self,
        base_url: Optional[str] = None,
        timeout: Optional[int] = None,
    ):
        """
        Initialize CKAN client.

        Args:
            base_url: CKAN instance URL (defaults to data.gov.ro)
            timeout: Request timeout in seconds
        """
        settings = get_settings()
        self.base_url = (base_url or CKAN_BASE_URL).rstrip("/")
        self.timeout = timeout or settings.ckan_request_timeout
        self.api_base = f"{self.base_url}/api/{CKAN_API_VERSION}/action"

    def _request(self, endpoint: str, params: Optional[dict] = None) -> dict:
        """
        Make API request to CKAN.

        Args:
            endpoint: API endpoint name (e.g., 'package_search')
            params: Query parameters

        Returns:
            Response data from API

        Raises:
            CKANError: If API returns an error
        """
        url = f"{self.api_base}/{endpoint}"

        try:
            response = requests.get(url, params=params, timeout=self.timeout)
            response.raise_for_status()
        except requests.RequestException as e:
            raise CKANError(f"Request failed: {e}", getattr(e.response, "status_code", None))

        data = response.json()

        if not data.get("success", False):
            error_msg = data.get("error", {}).get("message", "Unknown error")
            raise CKANError(f"API error: {error_msg}")

        return data.get("result", {})

    def search_datasets(
        self,
        query: str,
        rows: int = 10,
        start: int = 0,
    ) -> CKANSearchResult:
        """
        Search for datasets by keyword.

        Args:
            query: Search query string
            rows: Maximum number of results
            start: Offset for pagination

        Returns:
            CKANSearchResult with matching datasets
        """
        result = self._request(
            "package_search",
            params={
                "q": query,
                "rows": rows,
                "start": start,
            },
        )

        return CKANSearchResult(
            count=result.get("count", 0),
            results=[CKANDataset(**d) for d in result.get("results", [])],
        )

    def get_dataset(self, dataset_id: str) -> CKANDataset:
        """
        Get dataset by ID or slug.

        Args:
            dataset_id: Dataset ID (UUID) or name (slug)

        Returns:
            CKANDataset with full metadata and resources
        """
        result = self._request("package_show", params={"id": dataset_id})
        return CKANDataset(**result)

    def get_resource(self, resource_id: str) -> CKANResource:
        """
        Get resource by ID.

        Args:
            resource_id: Resource ID (UUID)

        Returns:
            CKANResource with metadata
        """
        result = self._request("resource_show", params={"id": resource_id})
        return CKANResource(**result)

    def discover_seap_datasets(self) -> list[CKANDataset]:
        """
        Discover SEAP (public procurement) datasets.

        Returns:
            List of SEAP-related datasets
        """
        # Search for 2025 public procurement data
        search_result = self.search_datasets("achizitii publice 2025", rows=50)
        return search_result.results

    def discover_onrc_datasets(self) -> list[CKANDataset]:
        """
        Discover ONRC (company registry) datasets.

        Returns:
            List of ONRC-related datasets
        """
        # Search for company registry data
        search_result = self.search_datasets("firme registrul comertului", rows=50)
        return search_result.results

    def discover_all_target_datasets(self) -> dict[str, CKANDataset]:
        """
        Discover all datasets needed for the MVP.

        Returns:
            Dictionary mapping dataset key to CKANDataset
        """
        from ..config.constants import DATASET_IDS

        datasets = {}

        for key, dataset_id in DATASET_IDS.items():
            try:
                console.print(f"[blue]Fetching dataset: {key}[/blue]")
                datasets[key] = self.get_dataset(dataset_id)
                console.print(
                    f"  [green]Found: {datasets[key].title}[/green] "
                    f"({len(datasets[key].resources)} resources)"
                )
            except CKANError as e:
                console.print(f"  [red]Error: {e.message}[/red]")

        return datasets
