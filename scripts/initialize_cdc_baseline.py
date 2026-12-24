"""Initialize the CDC baseline."""

import json
import logging

from ride_analytics.cdc.baseline import initialize_cdc_baseline


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    manifest = initialize_cdc_baseline()

    print("\nCDC baseline initialized successfully.\n")
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
