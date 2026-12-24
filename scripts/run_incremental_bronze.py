"""Run incremental Bronze CDC ingestion."""

import json
import logging

from ride_analytics.cdc.incremental_bronze import (
    run_incremental_bronze,
)


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    result = run_incremental_bronze(batch_size=10000)

    print("\nIncremental Bronze result:\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
