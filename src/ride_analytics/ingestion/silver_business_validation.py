"""Validate cross-table business consistency in Silver data."""

import json
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from ride_analytics.ingestion.silver_validation import (
    read_silver_manifest,
)
from ride_analytics.storage.minio_client import (
    get_bucket_name,
    get_minio_client,
)

PROJECT_ROOT = Path(__file__).resolve().parents[3]

TABLE_COLUMNS = {
    "rides": [
        "ride_id",
        "customer_id",
        "driver_id",
        "vehicle_id",
        "ride_status",
        "fare_amount",
        "booking_time",
    ],
    "vehicles": [
        "vehicle_id",
        "driver_id",
    ],
    "payments": [
        "ride_id",
        "customer_id",
        "amount",
        "payment_status",
    ],
    "ride_events": [
        "ride_id",
        "event_type",
        "event_timestamp",
    ],
}

EVENT_ORDER = {
    "RIDE_BOOKED": 0,
    "DRIVER_ASSIGNED": 1,
    "RIDE_STARTED": 2,
    "RIDE_COMPLETED": 3,
    "RIDE_CANCELLED": 3,
}


def download_silver_tables(client, bucket, run_id, manifest, directory):
    """Download only the Silver tables required for business checks."""
    paths = {}

    for table_name in TABLE_COLUMNS:
        entry = manifest["tables"][table_name]

        expected_path = f"silver/full_load/{run_id}/{table_name}/data.parquet"

        if entry["silver_object"] != expected_path:
            raise ValueError(f"Unexpected Silver object path: {table_name}")

        local_path = Path(directory) / f"{table_name}.parquet"

        client.fget_object(
            bucket_name=bucket,
            object_name=expected_path,
            file_path=str(local_path),
        )

        parquet_file = pq.ParquetFile(local_path)

        try:
            actual_rows = parquet_file.metadata.num_rows

            if actual_rows != entry["accepted_rows"]:
                raise ValueError(f"Row count mismatch for {table_name}")
        finally:
            parquet_file.close()

        paths[table_name] = local_path

    return paths


def read_records(path, columns):
    """Read selected columns in batches."""
    parquet_file = pq.ParquetFile(path)

    try:
        for batch in parquet_file.iter_batches(
            batch_size=10_000,
            columns=columns,
        ):
            yield from batch.to_pylist()

    finally:
        parquet_file.close()


def validate_business_rules(paths):
    """Check relationships and lifecycle consistency."""
    violations = {
        "payment_customer_mismatches": 0,
        "payment_amount_mismatches": 0,
        "payments_without_ride": 0,
        "vehicle_driver_mismatches": 0,
        "rides_without_vehicle": 0,
        "rides_without_payment": 0,
        "rides_with_multiple_payments": 0,
        "events_without_ride": 0,
        "rides_missing_booking_event": 0,
        "rides_missing_completion_event": 0,
        "rides_missing_cancellation_event": 0,
        "unexpected_completion_events": 0,
        "unexpected_cancellation_events": 0,
        "rides_with_event_time_order_errors": 0,
        "rides_with_events_before_booking": 0,
    }

    rides = {
        row["ride_id"]: row
        for row in read_records(
            paths["rides"],
            TABLE_COLUMNS["rides"],
        )
    }

    vehicles = {
        row["vehicle_id"]: row["driver_id"]
        for row in read_records(
            paths["vehicles"],
            TABLE_COLUMNS["vehicles"],
        )
    }

    payment_counts = Counter()
    payment_status_counts = Counter()
    ride_payment_status_counts = Counter()

    for payment in read_records(
        paths["payments"],
        TABLE_COLUMNS["payments"],
    ):
        ride_id = payment["ride_id"]
        payment_counts[ride_id] += 1

        payment_status = payment["payment_status"]
        payment_status_counts[payment_status] += 1

        ride = rides.get(ride_id)

        if ride is None:
            violations["payments_without_ride"] += 1
            continue

        ride_payment_status_counts[(ride["ride_status"], payment_status)] += 1

        if payment["customer_id"] != ride["customer_id"]:
            violations["payment_customer_mismatches"] += 1

        if payment["amount"] != ride["fare_amount"]:
            violations["payment_amount_mismatches"] += 1

    event_types = defaultdict(set)
    event_times = defaultdict(list)
    event_type_counts = Counter()

    for event in read_records(
        paths["ride_events"],
        TABLE_COLUMNS["ride_events"],
    ):
        ride_id = event["ride_id"]
        event_type = event["event_type"]
        timestamp = event["event_timestamp"]

        event_type_counts[event_type] += 1

        if ride_id not in rides:
            violations["events_without_ride"] += 1
            continue

        event_types[ride_id].add(event_type)

        if event_type in EVENT_ORDER:
            event_times[ride_id].append((EVENT_ORDER[event_type], timestamp))

    ride_status_counts = Counter()

    for ride_id, ride in rides.items():
        status = ride["ride_status"]
        ride_status_counts[status] += 1

        vehicle_id = ride["vehicle_id"]
        driver_id = ride["driver_id"]

        if vehicle_id is not None:
            if vehicle_id not in vehicles:
                violations["rides_without_vehicle"] += 1

            elif driver_id is not None and vehicles[vehicle_id] != driver_id:
                violations["vehicle_driver_mismatches"] += 1

        payment_count = payment_counts[ride_id]

        if payment_count == 0:
            violations["rides_without_payment"] += 1

        elif payment_count > 1:
            violations["rides_with_multiple_payments"] += 1

        events = event_types[ride_id]

        if "RIDE_BOOKED" not in events:
            violations["rides_missing_booking_event"] += 1

        if status == "COMPLETED":
            if "RIDE_COMPLETED" not in events:
                violations["rides_missing_completion_event"] += 1

        elif "RIDE_COMPLETED" in events:
            violations["unexpected_completion_events"] += 1

        if status == "CANCELLED":
            if "RIDE_CANCELLED" not in events:
                violations["rides_missing_cancellation_event"] += 1

        elif "RIDE_CANCELLED" in events:
            violations["unexpected_cancellation_events"] += 1

        ordered_events = sorted(
            event_times[ride_id],
            key=lambda item: item[0],
        )

        timestamps = [
            timestamp for _, timestamp in ordered_events if timestamp is not None
        ]

        if any(
            current < previous
            for previous, current in zip(
                timestamps,
                timestamps[1:],
                strict=False,
            )
        ):
            violations["rides_with_event_time_order_errors"] += 1

        booking_time = ride["booking_time"]

        if booking_time is not None and any(
            timestamp < booking_time for timestamp in timestamps
        ):
            violations["rides_with_events_before_booking"] += 1

    status_combinations = [
        {
            "ride_status": ride_status,
            "payment_status": payment_status,
            "count": count,
        }
        for (ride_status, payment_status), count in sorted(
            ride_payment_status_counts.items()
        )
    ]

    return {
        "total_rides": len(rides),
        "total_payments": sum(payment_counts.values()),
        "total_ride_events": sum(event_type_counts.values()),
        "violations": violations,
        "ride_status_distribution": dict(ride_status_counts),
        "payment_status_distribution": dict(payment_status_counts),
        "event_type_distribution": dict(event_type_counts),
        "ride_payment_status_distribution": status_combinations,
    }


def validate_silver_business_run(run_id):
    """Validate an existing completed Silver run."""
    client = get_minio_client()
    bucket = get_bucket_name()

    manifest = read_silver_manifest(
        client,
        bucket,
        run_id,
    )

    if manifest.get("silver_run_id") != run_id or manifest.get("status") != "completed":
        raise ValueError("Invalid Silver manifest.")

    with TemporaryDirectory() as temp_dir:
        paths = download_silver_tables(
            client,
            bucket,
            run_id,
            manifest,
            temp_dir,
        )

        results = validate_business_rules(paths)

    violations = results["violations"]

    # Payment coverage and multiplicity are dataset-specific
    # diagnostics, not universal business constraints.
    diagnostic_rules = {
        "rides_without_payment",
        "rides_with_multiple_payments",
    }

    errors = {
        rule: count
        for rule, count in violations.items()
        if rule not in diagnostic_rules and count > 0
    }

    warnings = {
        rule: violations[rule] for rule in diagnostic_rules if violations[rule] > 0
    }

    report = {
        "silver_run_id": run_id,
        "bronze_run_id": manifest["bronze_run_id"],
        "validated_at": datetime.now(UTC).isoformat(),
        "status": "FAIL" if errors else "PASS",
        "errors": errors,
        "warnings": warnings,
        "payment_status_note": (
            "Ride and payment status combinations are "
            "diagnostic distributions, not automatic errors."
        ),
        **results,
    }

    return report


def save_business_validation_report(report):
    """Save the business validation report locally."""
    directory = PROJECT_ROOT / "data" / "validation_reports"
    directory.mkdir(parents=True, exist_ok=True)

    path = directory / (f"silver_business_validation_{report['silver_run_id']}.json")

    path.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    return path
