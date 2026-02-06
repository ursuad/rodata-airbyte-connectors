"""Download manager for fetching raw data files."""

import json
import time
from datetime import datetime
from pathlib import Path
from typing import Optional

import requests
from rich.console import Console
from rich.progress import (
    BarColumn,
    DownloadColumn,
    Progress,
    TextColumn,
    TimeRemainingColumn,
    TransferSpeedColumn,
)

from ..config import get_settings
from .lockfile import TargetResource
from ..utils.hashing import compute_file_checksum

console = Console()


class DownloadMetadata:
    """Metadata about a downloaded file."""

    def __init__(
        self,
        resource_id: str,
        url: str,
        downloaded_at: datetime,
        file_path: Path,
        file_size: int,
        checksum: str,
        original_filename: str,
    ):
        self.resource_id = resource_id
        self.url = url
        self.downloaded_at = downloaded_at
        self.file_path = file_path
        self.file_size = file_size
        self.checksum = checksum
        self.original_filename = original_filename

    def to_dict(self) -> dict:
        """Convert to dictionary."""
        return {
            "resource_id": self.resource_id,
            "url": self.url,
            "downloaded_at": self.downloaded_at.isoformat(),
            "file_path": str(self.file_path),
            "file_size": self.file_size,
            "checksum_sha256": self.checksum,
            "original_filename": self.original_filename,
        }

    def save(self, metadata_path: Path) -> None:
        """Save metadata to JSON file."""
        with open(metadata_path, "w", encoding="utf-8") as f:
            json.dump(self.to_dict(), f, indent=2)


class Downloader:
    """Download manager with retry and progress tracking."""

    def __init__(
        self,
        output_dir: Optional[Path] = None,
        chunk_size: Optional[int] = None,
        max_retries: Optional[int] = None,
        retry_delay: Optional[float] = None,
    ):
        """
        Initialize downloader.

        Args:
            output_dir: Directory for downloaded files
            chunk_size: Download chunk size in bytes
            max_retries: Maximum number of retry attempts
            retry_delay: Delay between retries in seconds
        """
        settings = get_settings()

        self.output_dir = output_dir or settings.raw_dir
        self.chunk_size = chunk_size or settings.download_chunk_size
        self.max_retries = max_retries or settings.download_max_retries
        self.retry_delay = retry_delay or settings.download_retry_delay

    def _get_output_path(
        self,
        resource: TargetResource,
        release_id: str,
    ) -> tuple[Path, Path]:
        """
        Get output file path and metadata path.

        Returns:
            Tuple of (file_path, metadata_path)
        """
        # Structure: raw/data.gov.ro/{dataset_id}/{resource_id}/{release_id}/
        base_dir = (
            self.output_dir
            / "data.gov.ro"
            / resource.dataset_key
            / resource.resource_id
            / release_id
        )
        base_dir.mkdir(parents=True, exist_ok=True)

        # Determine extension from format or URL
        ext = ".dat"
        if resource.format:
            ext = f".{resource.format.lower()}"
        elif "." in resource.url:
            ext = Path(resource.url).suffix

        file_path = base_dir / f"original{ext}"
        metadata_path = base_dir / "metadata.json"

        return file_path, metadata_path

    def download(
        self,
        resource: TargetResource,
        release_id: str,
        force: bool = False,
    ) -> Optional[DownloadMetadata]:
        """
        Download a resource file.

        Args:
            resource: Resource to download
            release_id: Release ID for organizing downloads
            force: Force re-download even if file exists

        Returns:
            DownloadMetadata if successful, None otherwise
        """
        file_path, metadata_path = self._get_output_path(resource, release_id)

        # Check if already downloaded
        if file_path.exists() and metadata_path.exists() and not force:
            console.print(f"  [yellow]Skipping (already exists): {resource.name}[/yellow]")
            return None

        # Download with retries
        for attempt in range(self.max_retries):
            try:
                return self._download_file(resource, file_path, metadata_path)
            except Exception as e:
                console.print(f"  [red]Attempt {attempt + 1} failed: {e}[/red]")
                if attempt < self.max_retries - 1:
                    time.sleep(self.retry_delay * (attempt + 1))

        console.print(f"  [red]Failed to download: {resource.name}[/red]")
        return None

    def _download_file(
        self,
        resource: TargetResource,
        file_path: Path,
        metadata_path: Path,
    ) -> DownloadMetadata:
        """Actually download the file."""
        response = requests.get(resource.url, stream=True, timeout=60)
        response.raise_for_status()

        # Get total size from headers
        total_size = int(response.headers.get("content-length", 0))

        with Progress(
            TextColumn("[bold blue]{task.description}"),
            BarColumn(),
            DownloadColumn(),
            TransferSpeedColumn(),
            TimeRemainingColumn(),
        ) as progress:
            task = progress.add_task(
                f"Downloading {resource.name[:40]}...",
                total=total_size or None,
            )

            with open(file_path, "wb") as f:
                for chunk in response.iter_content(chunk_size=self.chunk_size):
                    if chunk:
                        f.write(chunk)
                        progress.advance(task, len(chunk))

        # Compute checksum
        checksum = compute_file_checksum(str(file_path))

        # Create metadata
        metadata = DownloadMetadata(
            resource_id=resource.resource_id,
            url=resource.url,
            downloaded_at=datetime.utcnow(),
            file_path=file_path,
            file_size=file_path.stat().st_size,
            checksum=checksum,
            original_filename=resource.name,
        )

        # Save metadata
        metadata.save(metadata_path)

        return metadata


def download_resource(
    resource: TargetResource,
    release_id: str,
    output_dir: Optional[Path] = None,
    force: bool = False,
) -> Optional[DownloadMetadata]:
    """
    Convenience function to download a single resource.

    Args:
        resource: Resource to download
        release_id: Release ID
        output_dir: Optional output directory
        force: Force re-download

    Returns:
        DownloadMetadata if successful
    """
    downloader = Downloader(output_dir=output_dir)
    return downloader.download(resource, release_id, force=force)


def download_all_resources(
    resources: list[TargetResource],
    release_id: str,
    output_dir: Optional[Path] = None,
    force: bool = False,
) -> list[DownloadMetadata]:
    """
    Download multiple resources.

    Args:
        resources: List of resources to download
        release_id: Release ID
        output_dir: Optional output directory
        force: Force re-download

    Returns:
        List of successful DownloadMetadata
    """
    downloader = Downloader(output_dir=output_dir)
    results = []

    console.print(f"\n[bold]Downloading {len(resources)} resources...[/bold]\n")

    for i, resource in enumerate(resources, 1):
        console.print(f"[{i}/{len(resources)}] {resource.name}")
        metadata = downloader.download(resource, release_id, force=force)
        if metadata:
            results.append(metadata)

    console.print(f"\n[green]Downloaded {len(results)}/{len(resources)} files[/green]")
    return results
