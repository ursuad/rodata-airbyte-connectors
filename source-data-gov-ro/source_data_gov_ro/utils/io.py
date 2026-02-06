"""File I/O utilities for reading various data formats."""

from pathlib import Path
from typing import Optional

import charset_normalizer
import polars as pl


def detect_encoding(file_path: Path, sample_size: int = 10000) -> str:
    """
    Detect file encoding using charset_normalizer.

    Args:
        file_path: Path to the file
        sample_size: Number of bytes to sample for detection

    Returns:
        Detected encoding name (defaults to utf-8)
    """
    with open(file_path, "rb") as f:
        raw = f.read(sample_size)

    result = charset_normalizer.from_bytes(raw)
    best = result.best()

    if best:
        return best.encoding

    return "utf-8"


def detect_csv_separator(file_path: Path, encoding: str = "utf-8") -> str:
    """
    Detect CSV separator by analyzing the first few lines.

    Args:
        file_path: Path to the CSV file
        encoding: File encoding

    Returns:
        Detected separator character
    """
    # Include ^ for ONRC files which use caret as separator
    separators = [",", ";", "\t", "|", "^"]

    with open(file_path, "r", encoding=encoding, errors="replace") as f:
        # Read first few lines
        lines = []
        for _ in range(5):
            line = f.readline()
            if not line:
                break
            lines.append(line)

    if not lines:
        return ","

    # Count occurrences of each separator in each line
    best_sep = ","
    best_consistency = 0

    for sep in separators:
        counts = [line.count(sep) for line in lines]
        if not counts or max(counts) == 0:
            continue

        # Check consistency (all lines should have similar count)
        if min(counts) > 0 and max(counts) == min(counts):
            consistency = min(counts)
            if consistency > best_consistency:
                best_consistency = consistency
                best_sep = sep

    return best_sep


_UNSET = object()  # Sentinel value for unset parameters


def read_csv_auto(
    file_path: Path,
    encoding: Optional[str] = None,
    separator: Optional[str] = None,
    quote_char: str | None = _UNSET,  # type: ignore
    **kwargs,
) -> pl.DataFrame:
    """
    Read CSV file with automatic encoding and separator detection.

    Args:
        file_path: Path to the CSV file
        encoding: Override encoding detection
        separator: Override separator detection
        quote_char: Quote character - use None to disable quoting, or omit for default (")
        **kwargs: Additional arguments passed to polars.read_csv

    Returns:
        Polars DataFrame
    """
    file_path = Path(file_path)

    # Detect encoding if not specified
    if encoding is None:
        encoding = detect_encoding(file_path)

    # Detect separator if not specified
    if separator is None:
        separator = detect_csv_separator(file_path, encoding)

    # Build read options
    read_opts: dict = {
        "encoding": encoding,
        "separator": separator,
        "infer_schema_length": 10000,
        "ignore_errors": True,
        "truncate_ragged_lines": True,
    }

    # Handle quote character - if explicitly passed (even as None), use it
    if quote_char is not _UNSET:
        read_opts["quote_char"] = quote_char

    # Merge with any additional kwargs
    read_opts.update(kwargs)

    # Read with Polars
    return pl.read_csv(file_path, **read_opts)


def read_xlsx(
    file_path: Path,
    sheet_name: Optional[str] = None,
    **kwargs,
) -> pl.DataFrame:
    """
    Read Excel XLSX file.

    Args:
        file_path: Path to the XLSX file
        sheet_name: Specific sheet to read (default: first sheet)
        **kwargs: Additional arguments passed to polars.read_excel

    Returns:
        Polars DataFrame
    """
    file_path = Path(file_path)

    # Use openpyxl engine for xlsx files
    if sheet_name:
        return pl.read_excel(
            file_path,
            sheet_name=sheet_name,
            engine="openpyxl",
            infer_schema_length=10000,
            **kwargs,
        )

    return pl.read_excel(
        file_path,
        engine="openpyxl",
        infer_schema_length=10000,
        **kwargs,
    )


def iter_xlsx_rows(
    file_path: Path,
    sheet_name: Optional[str] = None,
    batch_size: int = 10000,
):
    """
    Stream XLSX file rows in batches to reduce memory usage.

    Args:
        file_path: Path to the XLSX file
        sheet_name: Specific sheet to read (default: first/active sheet)
        batch_size: Number of rows per batch

    Yields:
        Polars DataFrames of batch_size rows each
    """
    from openpyxl import load_workbook
    from datetime import datetime, date

    file_path = Path(file_path)

    # Open workbook in read-only mode for memory efficiency
    wb = load_workbook(file_path, read_only=True, data_only=True)

    if sheet_name:
        ws = wb[sheet_name]
    else:
        ws = wb.active

    rows_iter = ws.iter_rows(values_only=True)

    # Get headers from first row
    headers = next(rows_iter, None)
    if headers is None:
        wb.close()
        return

    # Clean header names
    headers = [str(h).strip() if h else f"column_{i}" for i, h in enumerate(headers)]

    batch = []
    row_count = 0

    for row in rows_iter:
        # Convert row to dict
        row_dict = {}
        for i, value in enumerate(row):
            if i < len(headers):
                # Convert datetime objects to their date/datetime equivalents
                if isinstance(value, datetime):
                    row_dict[headers[i]] = value
                elif isinstance(value, date):
                    row_dict[headers[i]] = value
                else:
                    row_dict[headers[i]] = value

        batch.append(row_dict)
        row_count += 1

        if len(batch) >= batch_size:
            yield pl.DataFrame(batch)
            batch = []

    # Yield remaining rows
    if batch:
        yield pl.DataFrame(batch)

    wb.close()


def read_data_file(file_path: Path, **kwargs) -> pl.DataFrame:
    """
    Read data file based on extension.

    Automatically selects appropriate reader based on file extension.

    Args:
        file_path: Path to the data file
        **kwargs: Additional arguments passed to specific reader

    Returns:
        Polars DataFrame

    Raises:
        ValueError: If file extension is not supported
    """
    file_path = Path(file_path)
    suffix = file_path.suffix.lower()

    if suffix == ".csv":
        return read_csv_auto(file_path, **kwargs)
    elif suffix in (".xlsx", ".xls"):
        return read_xlsx(file_path, **kwargs)
    elif suffix == ".parquet":
        return pl.read_parquet(file_path, **kwargs)
    else:
        raise ValueError(f"Unsupported file format: {suffix}")
