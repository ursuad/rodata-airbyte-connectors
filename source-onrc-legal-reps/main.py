#!/usr/bin/env python3
"""Airbyte source connector entrypoint for ONRC Legal Representatives."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "shared"))

from airbyte_cdk.entrypoint import launch
from source_onrc_legal_reps import SourceOnrcLegalReps

if __name__ == "__main__":
    launch(SourceOnrcLegalReps(), sys.argv[1:])
