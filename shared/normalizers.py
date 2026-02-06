"""Data normalization functions for Romanian data.

Provides utilities for normalizing CUI, names, dates, and monetary values
commonly found in Romanian public data sources.
"""

import hashlib
import re
from datetime import date, datetime
from typing import Optional


def normalize_cui(value: str | int | float | None) -> Optional[str]:
    """
    Normalize Romanian CUI/CIF (fiscal identification code).

    - Removes 'RO' prefix (case insensitive)
    - Removes spaces, dashes, dots, commas
    - Returns digits only, or None if invalid/empty

    Examples:
        >>> normalize_cui("RO12345678")
        '12345678'
        >>> normalize_cui("ro 123-456-78")
        '12345678'
        >>> normalize_cui(12345678)
        '12345678'
    """
    if value is None:
        return None

    s = str(value).strip()
    if not s or s.lower() in ("nan", "none", "null", ""):
        return None

    # Remove RO prefix (case insensitive, with optional space)
    s = re.sub(r"^RO\s*", "", s, flags=re.IGNORECASE)

    # Remove common separators
    s = re.sub(r"[\s\-\.\,]", "", s)

    # Extract only digits
    digits = re.sub(r"[^\d]", "", s)

    return digits if digits else None


def normalize_name(value: str | None) -> str:
    """
    Normalize entity names.

    - Trims whitespace
    - Collapses multiple spaces to single space
    - Returns empty string for None/empty values

    Examples:
        >>> normalize_name("  COMPANY   NAME  ")
        'COMPANY NAME'
        >>> normalize_name(None)
        ''
    """
    if value is None:
        return ""
    return " ".join(str(value).split())


def parse_money(value: str | float | int | None) -> Optional[float]:
    """
    Parse Romanian monetary amounts.

    Handles:
    - Comma as decimal separator (European format): 1.234,56 -> 1234.56
    - Dot as thousands separator with comma decimal: 1.234,56 -> 1234.56
    - Standard format: 1,234.56 -> 1234.56
    - Currency symbols (RON, LEI, EUR, etc.)

    Examples:
        >>> parse_money("1.234,56")
        1234.56
        >>> parse_money("1,234.56")
        1234.56
        >>> parse_money("1.234.567,89 RON")
        1234567.89
    """
    if value is None:
        return None

    # Pass through numeric types
    if isinstance(value, (int, float)):
        if isinstance(value, float) and (value != value):  # NaN check
            return None
        return float(value)

    s = str(value).strip()
    if not s or s.lower() in ("nan", "none", "null", "-", ""):
        return None

    # Remove currency symbols and whitespace
    s = re.sub(r"[RON\sLEIEUR€$]", "", s, flags=re.IGNORECASE)
    s = s.strip()

    if not s:
        return None

    # Count dots and commas
    dots = s.count(".")
    commas = s.count(",")

    try:
        if commas == 0 and dots <= 1:
            # Simple format: 1234 or 1234.56
            return float(s)
        elif dots == 0 and commas == 1:
            # Could be: 1234,56 (European decimal) or 1,234 (US thousands)
            if re.search(r",\d{1,2}$", s):
                return float(s.replace(",", "."))
            else:
                return float(s.replace(",", ""))
        elif commas == 1 and dots >= 1:
            # Format: 1.234,56 (European) or 1,234.56 (US)
            last_comma = s.rfind(",")
            last_dot = s.rfind(".")

            if last_comma > last_dot:
                # European: 1.234,56 -> comma is decimal
                s = s.replace(".", "").replace(",", ".")
            else:
                # US: 1,234.56 -> dot is decimal
                s = s.replace(",", "")
            return float(s)
        elif dots >= 1 and commas == 0:
            # Multiple dots: 1.234.567 (European thousands only)
            if dots > 1:
                return float(s.replace(".", ""))
            return float(s)
        elif commas >= 1 and dots == 0:
            # Multiple commas: 1,234,567 (US thousands only)
            return float(s.replace(",", ""))
        else:
            return float(s.replace(",", "").replace(".", ""))
    except ValueError:
        return None


def parse_date(
    value: str | date | datetime | None,
    formats: list[str] | None = None,
) -> Optional[date]:
    """
    Parse dates with Romanian format support.

    Supports:
    - DD.MM.YYYY (Romanian standard)
    - DD/MM/YYYY
    - DD-MM-YYYY
    - YYYY-MM-DD (ISO)

    Examples:
        >>> parse_date("15.03.2025")
        datetime.date(2025, 3, 15)
        >>> parse_date("2025-03-15")
        datetime.date(2025, 3, 15)
    """
    if value is None:
        return None

    # Handle date/datetime objects
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value

    s = str(value).strip()
    if not s or s.lower() in ("nan", "none", "null", "nat", ""):
        return None

    # Default formats to try
    if formats is None:
        formats = [
            "%d.%m.%Y",  # Romanian: 15.03.2025
            "%d/%m/%Y",  # 15/03/2025
            "%d-%m-%Y",  # 15-03-2025
            "%Y-%m-%d",  # ISO: 2025-03-15
            "%Y/%m/%d",  # 2025/03/15
            "%d.%m.%y",  # Short year: 15.03.25
            "%d/%m/%y",
            "%Y-%m-%dT%H:%M:%S",
            "%Y-%m-%d %H:%M:%S",
        ]

    for fmt in formats:
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue

    return None


def extract_period_from_filename(filename: str) -> Optional[str]:
    """
    Extract source period from filename.

    Looks for patterns like T1, T2, Q1, Q2, etc.

    Examples:
        >>> extract_period_from_filename("Achizitii directe T1 2025.xlsx")
        '2025Q1'
        >>> extract_period_from_filename("contracts_Q3_2025.csv")
        '2025Q3'
    """
    # Try to find year
    year_match = re.search(r"20\d{2}", filename)
    year = year_match.group() if year_match else None

    # Try to find quarter
    quarter = None

    # Arabic numerals (T1, Q1, etc.)
    arabic_match = re.search(r"[TQ][_\s]*([1-4])(?:\b|_)", filename, re.IGNORECASE)
    if arabic_match:
        quarter = arabic_match.group(1)
    else:
        # Roman numerals (TI, TII, TIII, TIV)
        roman_match = re.search(r"T[_\s]*(IV|III|II|I)\b", filename, re.IGNORECASE)
        if roman_match:
            roman_to_arabic = {"I": "1", "II": "2", "III": "3", "IV": "4"}
            quarter = roman_to_arabic.get(roman_match.group(1).upper())

    if year and quarter:
        return f"{year}Q{quarter}"
    elif year:
        return year

    return None


def compute_row_hash(fields: list[str], row: dict) -> str:
    """
    Compute a deterministic hash for a row based on specified fields.

    Used to generate stable row IDs for deduplication.

    Args:
        fields: List of field names to include in hash
        row: Row data as dictionary

    Returns:
        SHA-256 hash string (first 16 chars)
    """
    values = []
    for field in sorted(fields):
        val = row.get(field, "")
        if val is None:
            val = ""
        values.append(str(val).strip().lower())

    combined = "|".join(values)
    return hashlib.sha256(combined.encode("utf-8")).hexdigest()[:16]
