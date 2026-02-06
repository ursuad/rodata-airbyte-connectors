"""Application settings using Pydantic."""

from functools import lru_cache
from pathlib import Path
from typing import Optional

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_prefix="RODATA_",
        env_file=".env",
        env_file_encoding="utf-8",
    )

    # Directories
    data_dir: Path = Path("data")
    locks_dir: Path = Path("locks")
    datasets_dir: Path = Path("datasets")

    # CKAN settings
    ckan_base_url: str = "https://data.gov.ro"
    ckan_request_timeout: int = 30

    # Download settings
    download_chunk_size: int = 8192
    download_max_retries: int = 3
    download_retry_delay: float = 1.0

    # Transform settings
    max_parse_errors_pct: float = 1.0  # Max 1% parse errors allowed

    # Leads settings
    repeat_purchase_threshold: int = 5

    # S3 settings (for future use)
    s3_bucket: Optional[str] = None
    s3_prefix: str = ""

    @property
    def raw_dir(self) -> Path:
        """Directory for raw downloaded files."""
        return self.data_dir / "raw"

    @property
    def curated_dir(self) -> Path:
        """Directory for curated/transformed files."""
        return self.data_dir / "curated"

    @property
    def releases_dir(self) -> Path:
        """Directory for release manifests."""
        return self.data_dir / "releases"

    def ensure_directories(self) -> None:
        """Create all required directories if they don't exist."""
        for dir_path in [
            self.raw_dir,
            self.curated_dir,
            self.releases_dir,
            self.locks_dir,
        ]:
            dir_path.mkdir(parents=True, exist_ok=True)


@lru_cache
def get_settings() -> Settings:
    """Get cached settings instance."""
    return Settings()
