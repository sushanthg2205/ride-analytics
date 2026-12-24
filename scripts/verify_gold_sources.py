"""Verify the Silver datasets available to Gold analytics."""

import logging

from ride_analytics.gold.source_loader import load_gold_sources


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    datasets, silver_manifest, city_manifest = load_gold_sources()

    print("\n========== GOLD SOURCE VERIFICATION ==========")

    print(f"\nSilver CDC manifest: {silver_manifest}")
    print(f"City reference manifest: {city_manifest}")

    print("\nSource datasets:")

    total_rows = 0

    for name, table in datasets.items():
        print(f"{name:<12} | rows={table.num_rows:<8} | columns={table.num_columns}")
        total_rows += table.num_rows

    print(f"\nTotal source rows: {total_rows}")

    print("\nRide columns:")
    print(datasets["rides"].column_names)

    print("\nPayment columns:")
    print(datasets["payments"].column_names)

    print("\nCity columns:")
    print(datasets["cities"].column_names)

    print("\nGold source verification PASSED.")


if __name__ == "__main__":
    main()
