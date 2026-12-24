"""Run the incremental Silver CDC processor."""

import json
import logging

from ride_analytics.cdc.incremental_silver_processor import (
    run_incremental_silver,
)


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    try:
        report = run_incremental_silver()

        if report is None:
            print("No unacknowledged CDC events.")

        else:
            print("\nIncremental Silver processing completed.")
            print(json.dumps(report, indent=2, default=str))

    except Exception:
        logging.exception("Incremental Silver processing failed.")
        raise


if __name__ == "__main__":
    main()
