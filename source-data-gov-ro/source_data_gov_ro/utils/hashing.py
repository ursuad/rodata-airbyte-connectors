"""Hashing utilities for generating stable row IDs."""

import hashlib
from typing import Any


def generate_source_row_id(
    resource_id: str,
    row_data: dict[str, Any],
    hash_fields: list[str],
) -> str:
    """
    Generate a stable row ID from key fields.

    The ID is a SHA256 hash truncated to 16 hex characters,
    providing reasonable uniqueness while keeping IDs compact.

    Args:
        resource_id: The CKAN resource ID this row came from
        row_data: Dictionary of row values
        hash_fields: List of field names to include in the hash

    Returns:
        A 16-character hex string

    Examples:
        >>> generate_source_row_id(
        ...     "abc123",
        ...     {"buyer_cui": "12345", "amount": 1000},
        ...     ["buyer_cui", "amount"]
        ... )
        'a1b2c3d4e5f6g7h8'  # Example output
    """
    # Build deterministic content string
    parts = [resource_id]

    # Sort fields for stability
    for field in sorted(hash_fields):
        value = row_data.get(field)
        if value is not None:
            # Convert to string and normalize
            str_value = str(value).strip()
            if str_value:
                parts.append(f"{field}={str_value}")

    content = "|".join(parts)
    hash_bytes = hashlib.sha256(content.encode("utf-8")).digest()

    # Return first 8 bytes as hex (16 chars)
    return hash_bytes[:8].hex()


def compute_file_checksum(file_path: str, algorithm: str = "sha256") -> str:
    """
    Compute checksum of a file.

    Args:
        file_path: Path to the file
        algorithm: Hash algorithm to use (sha256, md5, etc.)

    Returns:
        Hex digest of the file hash
    """
    hash_func = hashlib.new(algorithm)

    with open(file_path, "rb") as f:
        # Read in chunks to handle large files
        for chunk in iter(lambda: f.read(8192), b""):
            hash_func.update(chunk)

    return hash_func.hexdigest()
