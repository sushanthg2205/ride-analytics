"""Validate a completed Silver full-load run."""

import argparse
import json
import logging

from ride_analytics.ingestion.silver_validation import (
    save_validation_report,
    validate_silver_run,
)


def main():
    parser = argparse.ArgumentParser(
        description="Validate Silver Parquet outputs in MinIO."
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

    report = validate_silver_run(args.run_id)
    path = save_validation_report(report)

    print(json.dumps(report, indent=2))
    print(f"\nValidation report: {path}")

    if report["status"] != "PASS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
