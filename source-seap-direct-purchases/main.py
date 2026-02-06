#!/usr/bin/env python3
"""Airbyte source connector entrypoint for SEAP Direct Purchases."""

import sys
from pathlib import Path

# Add shared module to path
sys.path.insert(0, str(Path(__file__).parent.parent / "shared"))

from airbyte_cdk.entrypoint import launch
from source_seap_direct_purchases import SourceSeapDirectPurchases

if __name__ == "__main__":
    source = SourceSeapDirectPurchases()
    launch(source, sys.argv[1:])
