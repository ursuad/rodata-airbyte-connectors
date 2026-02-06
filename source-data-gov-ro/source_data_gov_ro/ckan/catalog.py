"""Catalog export functionality for CKAN datasets."""

import csv
import json
from datetime import datetime
from pathlib import Path
from typing import Optional

from pydantic import BaseModel, Field
from rich.console import Console
from rich.progress import Progress, SpinnerColumn, TextColumn

from .client import CKANClient
from .models import CKANDataset, CKANResource

console = Console()


class DatasetSummary(BaseModel):
    """Summary of a dataset for catalog export."""

    id: str
    name: str
    title: str
    organization: Optional[str] = None
    description: Optional[str] = None
    num_resources: int = 0
    formats: list[str] = Field(default_factory=list)
    total_size_bytes: Optional[int] = None
    created: Optional[datetime] = None
    modified: Optional[datetime] = None
    license: Optional[str] = None
    tags: list[str] = Field(default_factory=list)


class OrganizationSummary(BaseModel):
    """Summary of an organization publishing datasets."""

    id: str
    name: str
    title: str
    description: Optional[str] = None
    package_count: int = 0


class ResourceSummary(BaseModel):
    """Summary of a resource for catalog export."""

    id: str
    dataset_id: str
    dataset_name: str
    name: str
    format: Optional[str] = None
    size_bytes: Optional[int] = None
    url: str
    created: Optional[datetime] = None
    modified: Optional[datetime] = None


class CatalogExporter:
    """Export catalog of all datasets from CKAN."""

    def __init__(self, client: Optional[CKANClient] = None):
        """Initialize catalog exporter."""
        self.client = client or CKANClient()

    def fetch_all_datasets(
        self,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        page_size: int = 100,
    ) -> list[CKANDataset]:
        """
        Fetch all datasets from CKAN with pagination.

        Args:
            start_date: Only include datasets modified after this date
            end_date: Only include datasets modified before this date
            page_size: Number of datasets per API call

        Returns:
            List of all datasets
        """
        all_datasets: list[CKANDataset] = []
        offset = 0

        with Progress(
            SpinnerColumn(),
            TextColumn("[progress.description]{task.description}"),
            console=console,
        ) as progress:
            task = progress.add_task("Fetching datasets...", total=None)

            while True:
                progress.update(task, description=f"Fetching datasets... ({len(all_datasets)} found)")

                # Use package_search with empty query to get all datasets
                result = self.client.search_datasets(
                    query="*:*",  # Match all
                    rows=page_size,
                    start=offset,
                )

                if not result.results:
                    break

                # Filter by date if specified
                for dataset in result.results:
                    include = True

                    if start_date and dataset.metadata_modified:
                        # Handle timezone-naive datetimes
                        modified = dataset.metadata_modified
                        if modified.tzinfo is None:
                            from datetime import timezone
                            modified = modified.replace(tzinfo=timezone.utc)
                        if modified < start_date:
                            include = False

                    if end_date and dataset.metadata_modified:
                        modified = dataset.metadata_modified
                        if modified.tzinfo is None:
                            from datetime import timezone
                            modified = modified.replace(tzinfo=timezone.utc)
                        if modified > end_date:
                            include = False

                    if include:
                        all_datasets.append(dataset)

                offset += page_size

                # Check if we've fetched all
                if offset >= result.count:
                    break

            progress.update(task, description=f"Fetched {len(all_datasets)} datasets")

        return all_datasets

    def fetch_organizations(self) -> list[OrganizationSummary]:
        """
        Fetch all organizations from CKAN.

        Returns:
            List of organization summaries
        """
        result = self.client._request("organization_list", params={"all_fields": "true"})

        organizations = []
        for org in result:
            organizations.append(
                OrganizationSummary(
                    id=org.get("id", ""),
                    name=org.get("name", ""),
                    title=org.get("title", org.get("name", "")),
                    description=org.get("description"),
                    package_count=org.get("package_count", 0),
                )
            )

        return organizations

    def dataset_to_summary(self, dataset: CKANDataset) -> DatasetSummary:
        """Convert a CKANDataset to a summary."""
        formats = list(set(r.format for r in dataset.resources if r.format))
        total_size = sum(r.size for r in dataset.resources if r.size)
        tags = [t.get("name", "") for t in dataset.tags if t.get("name")]

        return DatasetSummary(
            id=dataset.id,
            name=dataset.name,
            title=dataset.title,
            organization=dataset.org_name,
            description=dataset.notes[:500] if dataset.notes else None,
            num_resources=len(dataset.resources),
            formats=formats,
            total_size_bytes=total_size if total_size > 0 else None,
            created=dataset.metadata_created,
            modified=dataset.metadata_modified,
            license=dataset.license_title or dataset.license_id,
            tags=tags,
        )

    def resource_to_summary(self, resource: CKANResource, dataset: CKANDataset) -> ResourceSummary:
        """Convert a CKANResource to a summary."""
        return ResourceSummary(
            id=resource.id,
            dataset_id=dataset.id,
            dataset_name=dataset.name,
            name=resource.name,
            format=resource.format,
            size_bytes=resource.size,
            url=resource.url,
            created=resource.created,
            modified=resource.last_modified,
        )

    def export_to_json(
        self,
        datasets: list[CKANDataset],
        output_path: Path,
        include_resources: bool = True,
    ) -> None:
        """
        Export datasets to JSON file.

        Args:
            datasets: List of datasets to export
            output_path: Path to output JSON file
            include_resources: Whether to include full resource details
        """
        output_path.parent.mkdir(parents=True, exist_ok=True)

        export_data = {
            "exported_at": datetime.utcnow().isoformat(),
            "total_datasets": len(datasets),
            "datasets": [],
        }

        for dataset in datasets:
            ds_dict = {
                "id": dataset.id,
                "name": dataset.name,
                "title": dataset.title,
                "organization": dataset.org_name,
                "description": dataset.notes,
                "license": dataset.license_title or dataset.license_id,
                "created": dataset.metadata_created.isoformat() if dataset.metadata_created else None,
                "modified": dataset.metadata_modified.isoformat() if dataset.metadata_modified else None,
                "tags": [t.get("name", "") for t in dataset.tags],
                "num_resources": len(dataset.resources),
            }

            if include_resources:
                ds_dict["resources"] = [
                    {
                        "id": r.id,
                        "name": r.name,
                        "format": r.format,
                        "size": r.size,
                        "url": r.url,
                    }
                    for r in dataset.resources
                ]

            export_data["datasets"].append(ds_dict)

        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(export_data, f, indent=2, ensure_ascii=False)

        console.print(f"[green]Exported to {output_path}[/green]")

    def export_datasets_csv(
        self,
        datasets: list[CKANDataset],
        output_path: Path,
    ) -> None:
        """
        Export dataset summaries to CSV.

        Args:
            datasets: List of datasets to export
            output_path: Path to output CSV file
        """
        output_path.parent.mkdir(parents=True, exist_ok=True)

        with open(output_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                "id",
                "name",
                "title",
                "organization",
                "description",
                "num_resources",
                "formats",
                "total_size_mb",
                "created",
                "modified",
                "license",
                "tags",
            ])

            for dataset in datasets:
                summary = self.dataset_to_summary(dataset)
                size_mb = round(summary.total_size_bytes / (1024 * 1024), 2) if summary.total_size_bytes else ""

                writer.writerow([
                    summary.id,
                    summary.name,
                    summary.title,
                    summary.organization or "",
                    (summary.description or "")[:200],  # Truncate for CSV
                    summary.num_resources,
                    "|".join(summary.formats),
                    size_mb,
                    summary.created.isoformat() if summary.created else "",
                    summary.modified.isoformat() if summary.modified else "",
                    summary.license or "",
                    "|".join(summary.tags),
                ])

        console.print(f"[green]Exported to {output_path}[/green]")

    def export_resources_csv(
        self,
        datasets: list[CKANDataset],
        output_path: Path,
    ) -> None:
        """
        Export all resources to CSV.

        Args:
            datasets: List of datasets
            output_path: Path to output CSV file
        """
        output_path.parent.mkdir(parents=True, exist_ok=True)

        with open(output_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                "resource_id",
                "dataset_id",
                "dataset_name",
                "name",
                "format",
                "size_mb",
                "url",
            ])

            for dataset in datasets:
                for resource in dataset.resources:
                    size_mb = round(resource.size / (1024 * 1024), 2) if resource.size else ""

                    writer.writerow([
                        resource.id,
                        dataset.id,
                        dataset.name,
                        resource.name,
                        resource.format or "",
                        size_mb,
                        resource.url,
                    ])

        console.print(f"[green]Exported to {output_path}[/green]")

    def export_organizations_csv(
        self,
        organizations: list[OrganizationSummary],
        output_path: Path,
    ) -> None:
        """
        Export organizations to CSV.

        Args:
            organizations: List of organizations
            output_path: Path to output CSV file
        """
        output_path.parent.mkdir(parents=True, exist_ok=True)

        # Sort by dataset count descending
        organizations = sorted(organizations, key=lambda o: o.package_count, reverse=True)

        with open(output_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["id", "name", "title", "description", "dataset_count"])

            for org in organizations:
                writer.writerow([
                    org.id,
                    org.name,
                    org.title,
                    (org.description or "")[:200],
                    org.package_count,
                ])

        console.print(f"[green]Exported to {output_path}[/green]")

    def identify_high_value_datasets(
        self,
        datasets: list[CKANDataset],
        keywords: Optional[list[str]] = None,
    ) -> list[tuple[CKANDataset, int]]:
        """
        Score and rank datasets for investigative journalism value.

        Args:
            datasets: List of datasets to score
            keywords: Additional keywords to boost relevance

        Returns:
            List of (dataset, score) tuples sorted by score descending
        """
        # Default high-value keywords for investigative journalism
        default_keywords = [
            "achizitii", "seap", "contracte", "licitatii",  # Procurement
            "firme", "societati", "onrc", "registrul",  # Companies
            "buget", "cheltuieli", "plati", "finante",  # Budget/Finance
            "cadastru", "imobile", "proprietati", "vanzari",  # Property
            "fonduri", "subventii", "beneficiari",  # Subsidies
            "declaratii", "avere", "interese",  # Asset declarations
            "salarii", "functionari", "angajati",  # Public salaries
            "amenzi", "sanctiuni", "controale",  # Enforcement
        ]

        keywords = keywords or default_keywords

        scored_datasets = []

        for dataset in datasets:
            score = 0

            # Search text to check
            search_text = " ".join([
                dataset.title.lower(),
                (dataset.notes or "").lower(),
                dataset.name.lower(),
            ])

            # Keyword matches
            for keyword in keywords:
                if keyword.lower() in search_text:
                    score += 10

            # Boost for data file resources
            data_resources = [r for r in dataset.resources if r.is_data_file]
            score += len(data_resources) * 5

            # Boost for larger datasets
            total_size = sum(r.size for r in dataset.resources if r.size)
            if total_size > 100 * 1024 * 1024:  # > 100 MB
                score += 20
            elif total_size > 10 * 1024 * 1024:  # > 10 MB
                score += 10

            # Boost for recent data
            if dataset.metadata_modified:
                from datetime import timezone
                now = datetime.now(timezone.utc)
                modified = dataset.metadata_modified.replace(tzinfo=timezone.utc) if dataset.metadata_modified.tzinfo is None else dataset.metadata_modified
                days_old = (now - modified).days
                if days_old < 30:
                    score += 15
                elif days_old < 90:
                    score += 10
                elif days_old < 365:
                    score += 5

            # Boost for structured formats
            formats = {r.format for r in dataset.resources if r.format}
            if "CSV" in formats or "XLSX" in formats or "XLS" in formats:
                score += 10

            if score > 0:
                scored_datasets.append((dataset, score))

        # Sort by score descending
        scored_datasets.sort(key=lambda x: x[1], reverse=True)

        return scored_datasets

    def export_high_value_csv(
        self,
        scored_datasets: list[tuple[CKANDataset, int]],
        output_path: Path,
        top_n: int = 100,
    ) -> None:
        """
        Export high-value datasets to CSV.

        Args:
            scored_datasets: List of (dataset, score) tuples
            output_path: Path to output CSV file
            top_n: Number of top datasets to export
        """
        output_path.parent.mkdir(parents=True, exist_ok=True)

        with open(output_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                "rank",
                "score",
                "id",
                "title",
                "organization",
                "num_resources",
                "formats",
                "total_size_mb",
                "modified",
            ])

            for rank, (dataset, score) in enumerate(scored_datasets[:top_n], 1):
                summary = self.dataset_to_summary(dataset)
                size_mb = round(summary.total_size_bytes / (1024 * 1024), 2) if summary.total_size_bytes else ""

                writer.writerow([
                    rank,
                    score,
                    summary.id,
                    summary.title,
                    summary.organization or "",
                    summary.num_resources,
                    "|".join(summary.formats),
                    size_mb,
                    summary.modified.isoformat() if summary.modified else "",
                ])

        console.print(f"[green]Exported top {min(top_n, len(scored_datasets))} high-value datasets to {output_path}[/green]")


def export_catalog(
    output_dir: Path,
    start_date: Optional[datetime] = None,
    end_date: Optional[datetime] = None,
    format: str = "all",
) -> None:
    """
    Export full catalog of data.gov.ro datasets.

    Args:
        output_dir: Directory to write output files
        start_date: Only include datasets modified after this date
        end_date: Only include datasets modified before this date
        format: Output format ('json', 'csv', or 'all')
    """
    exporter = CatalogExporter()

    console.print("\n[bold]Exporting data.gov.ro catalog[/bold]\n")

    # Fetch all datasets
    console.print("[blue]Fetching datasets...[/blue]")
    datasets = exporter.fetch_all_datasets(start_date=start_date, end_date=end_date)
    console.print(f"  Found {len(datasets)} datasets")

    # Fetch organizations
    console.print("[blue]Fetching organizations...[/blue]")
    organizations = exporter.fetch_organizations()
    console.print(f"  Found {len(organizations)} organizations")

    # Identify high-value datasets
    console.print("[blue]Scoring datasets for investigative value...[/blue]")
    high_value = exporter.identify_high_value_datasets(datasets)
    console.print(f"  Found {len(high_value)} potentially valuable datasets")

    # Export
    console.print("\n[blue]Exporting catalog files...[/blue]")

    if format in ("json", "all"):
        exporter.export_to_json(datasets, output_dir / "all_datasets.json")

    if format in ("csv", "all"):
        exporter.export_datasets_csv(datasets, output_dir / "datasets_summary.csv")
        exporter.export_resources_csv(datasets, output_dir / "resources.csv")
        exporter.export_organizations_csv(organizations, output_dir / "organizations.csv")
        exporter.export_high_value_csv(high_value, output_dir / "high_value_datasets.csv")

    console.print(f"\n[green]Catalog exported to {output_dir}[/green]")
