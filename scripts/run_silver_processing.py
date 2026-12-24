"""Run Silver processing for a completed Bronze load."""

import argparse
import json
import logging

from ride_analytics.ingestion.silver_processing import (
    run_silver_processing,
)


def main():
    parser = argparse.ArgumentParser(
        description="Process a Bronze full-load run into Silver."
    )

    parser.add_argument(
        "--bronze-run-id",
        required=True,
        help="Completed Bronze full-load run ID.",
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    try:
        report = run_silver_processing(args.bronze_run_id)

        print("\nSilver processing completed successfully.")
        print(json.dumps(report, indent=2))

    except Exception:
        logging.exception("Silver processing failed")
        raise


if __name__ == "__main__":
    main()
