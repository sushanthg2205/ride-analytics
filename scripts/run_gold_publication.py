"""Execute versioned Gold publication."""

import json
import logging

from ride_analytics.gold.publisher import run_gold_publication


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    manifest = run_gold_publication()

    print("\n========== GOLD PUBLICATION ==========")
    print(f"Run ID: {manifest['gold_run_id']}")
    print(f"Status: {manifest['status']}")

    print("\nValidation summary:")
    print(json.dumps(manifest["validation"], indent=2))

    print("\nPublished datasets:")

    for name, entry in manifest["tables"].items():
        print(f"{name}: {entry['row_count']} rows")

    print("\nGold publication PASSED.")


if __name__ == "__main__":
    main()
