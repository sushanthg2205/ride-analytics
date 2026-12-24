"""Build driver performance and vehicle utilization Gold datasets."""

from collections import defaultdict
from decimal import Decimal

import pyarrow as pa

from ride_analytics.gold.daily_metrics import percentage

DRIVER_SCHEMA = pa.schema(
    [
        pa.field("driver_id", pa.int64()),
        pa.field("city_id", pa.int64()),
        pa.field("is_active", pa.bool_()),
        pa.field("rating", pa.decimal128(20, 6)),
        pa.field("assigned_rides", pa.int64()),
        pa.field("completed_rides", pa.int64()),
        pa.field("cancelled_rides", pa.int64()),
        pa.field("other_rides", pa.int64()),
        pa.field("completion_rate_pct", pa.float64()),
        pa.field("completed_distance_km", pa.decimal128(24, 6)),
    ]
)

VEHICLE_SCHEMA = pa.schema(
    [
        pa.field("vehicle_id", pa.int64()),
        pa.field("driver_id", pa.int64()),
        pa.field("vehicle_type", pa.string()),
        pa.field("assigned_rides", pa.int64()),
        pa.field("completed_rides", pa.int64()),
        pa.field("cancelled_rides", pa.int64()),
        pa.field("other_rides", pa.int64()),
        pa.field("completion_rate_pct", pa.float64()),
        pa.field("completed_distance_km", pa.decimal128(24, 6)),
    ]
)


def empty_metrics():
    return {
        "assigned_rides": 0,
        "completed_rides": 0,
        "cancelled_rides": 0,
        "other_rides": 0,
        "completed_distance_km": Decimal("0"),
    }


def update_metrics(metrics, status, distance):
    metrics["assigned_rides"] += 1

    if status == "COMPLETED":
        metrics["completed_rides"] += 1
        if distance is not None:
            metrics["completed_distance_km"] += distance

    elif status == "CANCELLED":
        metrics["cancelled_rides"] += 1

    else:
        metrics["other_rides"] += 1


def aggregate_ride_usage(rides):
    """Aggregate independently by assigned driver and vehicle."""

    driver_metrics = defaultdict(empty_metrics)
    vehicle_metrics = defaultdict(empty_metrics)

    columns = rides.select(["driver_id", "vehicle_id", "ride_status", "distance_km"])

    for batch in columns.to_batches(max_chunksize=10000):
        for row in batch.to_pylist():
            driver_id = row["driver_id"]
            vehicle_id = row["vehicle_id"]
            status = row["ride_status"]
            distance = row["distance_km"]

            if driver_id is not None:
                update_metrics(driver_metrics[driver_id], status, distance)

            if vehicle_id is not None:
                update_metrics(vehicle_metrics[vehicle_id], status, distance)

    return driver_metrics, vehicle_metrics


def build_driver_performance(drivers, driver_metrics):
    records = []

    columns = drivers.select(["driver_id", "city_id", "is_active", "rating"])

    for driver in columns.to_pylist():
        metrics = driver_metrics.get(driver["driver_id"], empty_metrics())

        records.append(
            {
                **driver,
                **metrics,
                "completion_rate_pct": percentage(
                    metrics["completed_rides"],
                    metrics["assigned_rides"],
                ),
            }
        )

    return pa.Table.from_pylist(records, schema=DRIVER_SCHEMA)


def build_vehicle_utilization(vehicles, vehicle_metrics):
    records = []

    columns = vehicles.select(["vehicle_id", "driver_id", "vehicle_type"])

    for vehicle in columns.to_pylist():
        metrics = vehicle_metrics.get(vehicle["vehicle_id"], empty_metrics())

        records.append(
            {
                **vehicle,
                **metrics,
                "completion_rate_pct": percentage(
                    metrics["completed_rides"],
                    metrics["assigned_rides"],
                ),
            }
        )

    return pa.Table.from_pylist(records, schema=VEHICLE_SCHEMA)
