#!/usr/bin/env python3
"""Entry point for the data.gov.ro Airbyte source connector."""

import sys

from airbyte_cdk.entrypoint import launch

from source_data_gov_ro import SourceDataGovRo


def run():
    """Run the source connector."""
    source = SourceDataGovRo()
    launch(source, sys.argv[1:])


if __name__ == "__main__":
    run()
