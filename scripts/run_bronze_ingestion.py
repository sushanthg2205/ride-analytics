import json
import logging

from ride_analytics.ingestion.bronze_ingestion import (
    run_bronze_full_load,
)


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    try:
        manifest = run_bronze_full_load()

        print("\nBronze ingestion completed successfully.")
        print(json.dumps(manifest, indent=2))

    except Exception:
        logging.exception("Bronze ingestion failed")
        raise


if __name__ == "__main__":
    main()
