"""Pydantic models for CKAN API responses."""

from datetime import datetime
from typing import Any, Optional

from pydantic import BaseModel, Field, field_validator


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
        return self.format in ("XLSX", "XLS", "APPLICATION/VND.OPENXMLFORMATS-OFFICEDOCUMENT.SPREADSHEETML.SHEET")

    @property
    def is_data_file(self) -> bool:
        """Check if resource is a supported data file."""
        return self.is_csv or self.is_xlsx


class CKANDataset(BaseModel):
    """A CKAN dataset (package) with metadata and resources."""

    id: str
    name: str  # URL slug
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

    def find_resources_by_name(self, pattern: str) -> list[CKANResource]:
        """Find resources matching a name pattern (regex)."""
        import re

        regex = re.compile(pattern, re.IGNORECASE)
        return [r for r in self.resources if regex.search(r.name)]


class CKANSearchResult(BaseModel):
    """Result from CKAN package_search API."""

    count: int
    results: list[CKANDataset]


class CKANError(Exception):
    """Exception raised for CKAN API errors."""

    def __init__(self, message: str, status_code: Optional[int] = None):
        self.message = message
        self.status_code = status_code
        super().__init__(self.message)
