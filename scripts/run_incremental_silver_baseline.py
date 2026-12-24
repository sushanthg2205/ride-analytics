"""Run the incremental CDC Silver baseline."""

import argparse
import json
import logging

from ride_analytics.cdc.incremental_silver import (
    run_incremental_silver_baseline,
)


def main():
    parser = argparse.ArgumentParser(
        description="Create the incremental CDC Silver baseline."
    )

    parser.add_argument(
        "--city-silver-run-id",
        default="20261223T141253Z_4c72ffed",
        help="Existing validated full-load Silver run containing cities.",
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    try:
        report = run_incremental_silver_baseline(
            city_reference_silver_run_id=args.city_silver_run_id,
        )

        print("\nIncremental Silver baseline completed.")
        print(json.dumps(report, indent=2))

    except Exception:
        logging.exception("Incremental Silver baseline failed.")
        raise


if __name__ == "__main__":
    main()
