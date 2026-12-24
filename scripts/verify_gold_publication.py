"""Independently verify a published Gold run in MinIO."""

import argparse
import logging

from ride_analytics.cdc.incremental_silver_processor import (
    read_json_object,
    read_parquet_object,
)
from ride_analytics.storage.minio_client import (
    get_bucket_name,
    get_minio_client,
)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("run_id")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO)

    client = get_minio_client()
    bucket = get_bucket_name()

    prefix = f"gold/analytics/{args.run_id}"
    manifest_path = f"{prefix}/manifest.json"

    manifest = read_json_object(client, bucket, manifest_path)

    if manifest["status"] != "completed":
        raise ValueError("Gold run is not completed.")

    if manifest["gold_run_id"] != args.run_id:
        raise ValueError("Gold run ID mismatch.")

    expected_datasets = {
        "daily_ride_kpis",
        "revenue_analytics",
        "driver_performance",
        "vehicle_utilization",
        "customer_analytics",
        "city_performance",
    }

    if set(manifest["tables"]) != expected_datasets:
        raise ValueError("Gold dataset list mismatch.")

    total_rows = 0

    print("\n========== GOLD MANIFEST VERIFICATION ==========")
    print(f"Run ID: {args.run_id}")
    print(f"Silver source: {manifest['source_silver_manifest']}")

    for name, entry in manifest["tables"].items():
        expected_path = f"{prefix}/{name}.parquet"

        if entry["gold_object"] != expected_path:
            raise ValueError(f"{name}: unexpected object path.")

        table = read_parquet_object(
            client,
            bucket,
            entry["gold_object"],
        )

        if table.num_rows != entry["row_count"]:
            raise ValueError(f"{name}: row count mismatch.")

        total_rows += table.num_rows
        print(f"{name}: {table.num_rows} rows verified")

    if total_rows != manifest["validation"]["total_gold_rows"]:
        raise ValueError("Total Gold row count mismatch.")

    print(f"\nTotal verified rows: {total_rows}")
    print("Gold manifest verification PASSED.")


if __name__ == "__main__":
    main()
