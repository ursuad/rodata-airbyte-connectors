#!/usr/bin/env python3
"""Airbyte source connector entrypoint for ONRC Companies."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "shared"))

from airbyte_cdk.entrypoint import launch
from source_onrc_companies import SourceOnrcCompanies

if __name__ == "__main__":
    launch(SourceOnrcCompanies(), sys.argv[1:])
