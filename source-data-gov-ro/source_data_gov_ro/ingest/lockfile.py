"""Lockfile management for tracking target datasets and resources."""

import json
from datetime import datetime
from pathlib import Path
from typing import Optional

from pydantic import BaseModel, Field

from ..ckan.models import CKANDataset, CKANResource
from ..config import get_settings


class TargetResource(BaseModel):
    """A resource to be ingested."""

    resource_id: str
    name: str
    url: str
    format: Optional[str] = None
    size: Optional[int] = None
    dataset_key: str  # e.g., "seap_direct_purchases"
    table_name: str  # Target table name

    @classmethod
    def from_ckan_resource(
        cls,
        resource: CKANResource,
        dataset_key: str,
        table_name: str,
    ) -> "TargetResource":
        """Create from CKAN resource."""
        return cls(
            resource_id=resource.id,
            name=resource.name,
            url=resource.url,
            format=resource.format,
            size=resource.size,
            dataset_key=dataset_key,
            table_name=table_name,
        )


class TargetDataset(BaseModel):
    """A dataset with resources to be ingested."""

    dataset_id: str
    name: str
    title: str
    resources: list[TargetResource] = Field(default_factory=list)

    @classmethod
    def from_ckan_dataset(
        cls,
        dataset: CKANDataset,
        resources: list[TargetResource],
    ) -> "TargetDataset":
        """Create from CKAN dataset."""
        return cls(
            dataset_id=dataset.id,
            name=dataset.name,
            title=dataset.title,
            resources=resources,
        )


class Lockfile(BaseModel):
    """Lockfile containing target datasets and resources."""

    version: str = "1.0"
    created_at: datetime = Field(default_factory=datetime.utcnow)
    updated_at: datetime = Field(default_factory=datetime.utcnow)
    datasets: dict[str, TargetDataset] = Field(default_factory=dict)

    def add_dataset(self, key: str, dataset: TargetDataset) -> None:
        """Add or update a dataset."""
        self.datasets[key] = dataset
        self.updated_at = datetime.utcnow()

    def get_all_resources(self) -> list[TargetResource]:
        """Get all resources from all datasets."""
        resources = []
        for dataset in self.datasets.values():
            resources.extend(dataset.resources)
        return resources

    def get_resources_for_table(self, table_name: str) -> list[TargetResource]:
        """Get all resources for a specific table."""
        return [
            r for r in self.get_all_resources() if r.table_name == table_name
        ]

    def save(self, path: Optional[Path] = None) -> Path:
        """Save lockfile to disk."""
        if path is None:
            settings = get_settings()
            path = settings.locks_dir / "ckan_targets.json"

        path.parent.mkdir(parents=True, exist_ok=True)

        with open(path, "w", encoding="utf-8") as f:
            json.dump(self.model_dump(mode="json"), f, indent=2, default=str)

        return path

    @classmethod
    def load(cls, path: Optional[Path] = None) -> "Lockfile":
        """Load lockfile from disk."""
        if path is None:
            settings = get_settings()
            path = settings.locks_dir / "ckan_targets.json"

        if not path.exists():
            return cls()

        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)

        return cls(**data)


def create_lockfile_from_ckan(
    seap_dataset: CKANDataset,
    onrc_dataset: CKANDataset,
) -> Lockfile:
    """
    Create a lockfile from discovered CKAN datasets.

    Args:
        seap_dataset: SEAP 2025 dataset
        onrc_dataset: ONRC companies dataset

    Returns:
        Populated Lockfile
    """
    import re

    from ..config.constants import ONRC_RESOURCES, SEAP_RESOURCE_PATTERNS

    lockfile = Lockfile()

    # Process SEAP dataset
    seap_resources = []

    # Direct purchases
    pattern = SEAP_RESOURCE_PATTERNS["direct_purchases"]
    for resource in seap_dataset.resources:
        if re.search(pattern, resource.name, re.IGNORECASE):
            seap_resources.append(
                TargetResource.from_ckan_resource(
                    resource,
                    dataset_key="seap_2025",
                    table_name="seap_direct_purchases",
                )
            )

    # Contracts (awarded)
    pattern = SEAP_RESOURCE_PATTERNS["contracts"]
    for resource in seap_dataset.resources:
        if re.search(pattern, resource.name, re.IGNORECASE):
            seap_resources.append(
                TargetResource.from_ckan_resource(
                    resource,
                    dataset_key="seap_2025",
                    table_name="seap_awarded_contracts",
                )
            )

    lockfile.add_dataset(
        "seap_2025",
        TargetDataset.from_ckan_dataset(seap_dataset, seap_resources),
    )

    # Process ONRC dataset
    onrc_resources = []

    for resource in onrc_dataset.resources:
        # Companies
        if ONRC_RESOURCES["companies"] in resource.name:
            onrc_resources.append(
                TargetResource.from_ckan_resource(
                    resource,
                    dataset_key="onrc_companies",
                    table_name="onrc_companies",
                )
            )
        # Legal representatives
        elif ONRC_RESOURCES["legal_reps"] in resource.name:
            onrc_resources.append(
                TargetResource.from_ckan_resource(
                    resource,
                    dataset_key="onrc_companies",
                    table_name="onrc_legal_reps",
                )
            )

    lockfile.add_dataset(
        "onrc_companies",
        TargetDataset.from_ckan_dataset(onrc_dataset, onrc_resources),
    )

    return lockfile
