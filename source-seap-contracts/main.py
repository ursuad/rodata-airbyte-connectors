#!/usr/bin/env python3
"""Airbyte source connector entrypoint for SEAP Awarded Contracts."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "shared"))

from airbyte_cdk.entrypoint import launch
from source_seap_contracts import SourceSeapContracts

if __name__ == "__main__":
    launch(SourceSeapContracts(), sys.argv[1:])
