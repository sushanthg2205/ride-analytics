"""Run business validation for a completed Silver run."""

import argparse
import json
import logging

from ride_analytics.ingestion.silver_business_validation import (
    save_business_validation_report,
    validate_silver_business_run,
)


def main():
    parser = argparse.ArgumentParser(
        description="Validate Silver business consistency."
    )

    parser.add_argument(
        "--run-id",
        required=True,
        help="Completed Silver run ID.",
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    report = validate_silver_business_run(args.run_id)

    path = save_business_validation_report(report)

    print(json.dumps(report, indent=2))
    print(f"\nBusiness validation report: {path}")

    if report["status"] != "PASS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
