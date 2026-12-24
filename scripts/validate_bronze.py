"""Run Bronze validation for a specified ingestion run."""

import argparse
import json
import logging

from ride_analytics.ingestion.bronze_validation import (
    save_validation_report,
    validate_bronze_run,
)


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    parser = argparse.ArgumentParser(description="Validate a Bronze full-load run.")
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()

    report = validate_bronze_run(args.run_id)
    report_path = save_validation_report(report)

    print("\nBronze validation report:")
    print(json.dumps(report, indent=2))

    print(f"\nReport saved to: {report_path}")

    if not report["bronze_passed"]:
        raise SystemExit(1)

    print("\nBronze validation: PASS")

    if not report["source_counts_match"]:
        print(
            "WARNING: Current source counts differ from Bronze. "
            "Investigate whether source data changed after ingestion."
        )


if __name__ == "__main__":
    main()
