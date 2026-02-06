"""Data ingestion module for downloading and managing raw data."""

from .downloader import Downloader, download_resource
from .lockfile import Lockfile, TargetDataset, TargetResource

__all__ = [
    "Downloader",
    "download_resource",
    "Lockfile",
    "TargetDataset",
    "TargetResource",
]
