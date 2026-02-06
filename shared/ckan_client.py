"""CKAN API client for data.gov.ro.

Simplified client for use in Airbyte connectors.
"""

import logging
from datetime import datetime
from typing import Any, Optional

import requests
from pydantic import BaseModel, Field, field_validator

logger = logging.getLogger("airbyte")

CKAN_API_VERSION = "3"
DEFAULT_TIMEOUT = 120


class CKANResource(BaseModel):
    """A CKAN resource (file) within a dataset."""

    id: str
    name: Optional[str] = None
    description: Optional[str] = None
    format: Optional[str] = None
    url: str
    size: Optional[int] = None
    mimetype: Optional[str] = None
    created: Optional[datetime] = None
    last_modified: Optional[datetime] = None
    hash: Optional[str] = None

    @field_validator("format", mode="before")
    @classmethod
    def normalize_format(cls, v: Any) -> Optional[str]:
        """Normalize format to uppercase."""
        if v is None:
            return None
        return str(v).upper().strip()

    @property
    def is_csv(self) -> bool:
        """Check if resource is a CSV file."""
        return self.format in ("CSV", "TEXT/CSV")

    @property
    def is_xlsx(self) -> bool:
        """Check if resource is an Excel file."""
        return self.format in (
            "XLSX", "XLS",
            "APPLICATION/VND.OPENXMLFORMATS-OFFICEDOCUMENT.SPREADSHEETML.SHEET"
        )

    @property
    def is_data_file(self) -> bool:
        """Check if resource is a supported data file."""
        return self.is_csv or self.is_xlsx


class CKANDataset(BaseModel):
    """A CKAN dataset (package) with metadata and resources."""

    id: str
    name: str
    title: str
    notes: Optional[str] = Field(default=None, description="Description")
    license_id: Optional[str] = None
    license_title: Optional[str] = None
    organization: Optional[dict[str, Any]] = None
    resources: list[CKANResource] = Field(default_factory=list)
    metadata_created: Optional[datetime] = None
    metadata_modified: Optional[datetime] = None
    tags: list[dict[str, Any]] = Field(default_factory=list)

    @property
    def org_name(self) -> Optional[str]:
        """Get organization name."""
        if self.organization:
            return self.organization.get("title") or self.organization.get("name")
        return None

    @property
    def data_resources(self) -> list[CKANResource]:
        """Get only data file resources (CSV, XLSX)."""
        return [r for r in self.resources if r.is_data_file]


class CKANError(Exception):
    """Exception raised for CKAN API errors."""

    def __init__(self, message: str, status_code: Optional[int] = None):
        self.message = message
        self.status_code = status_code
        super().__init__(self.message)


class CKANClient:
    """Client for interacting with CKAN API."""

    def __init__(
        self,
        base_url: str = "https://data.gov.ro",
        timeout: int = DEFAULT_TIMEOUT,
    ):
        """
        Initialize CKAN client.

        Args:
            base_url: CKAN instance URL (defaults to data.gov.ro)
            timeout: Request timeout in seconds
        """
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.api_base = f"{self.base_url}/api/{CKAN_API_VERSION}/action"

    def _request(self, endpoint: str, params: Optional[dict] = None) -> dict:
        """Make API request to CKAN."""
        url = f"{self.api_base}/{endpoint}"

        try:
            response = requests.get(url, params=params, timeout=self.timeout)
            response.raise_for_status()
        except requests.RequestException as e:
            raise CKANError(
                f"Request failed: {e}",
                getattr(e.response, "status_code", None)
            )

        data = response.json()

        if not data.get("success", False):
            error_msg = data.get("error", {}).get("message", "Unknown error")
            raise CKANError(f"API error: {error_msg}")

        return data.get("result", {})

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

    def search_datasets(self, query: str, rows: int = 10) -> list[CKANDataset]:
        """Search for datasets by keyword."""
        result = self._request(
            "package_search",
            params={"q": query, "rows": rows},
        )
        return [CKANDataset(**d) for d in result.get("results", [])]
