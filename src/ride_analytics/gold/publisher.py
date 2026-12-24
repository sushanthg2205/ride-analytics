"""Publish validated Gold analytics as versioned Parquet files."""

import logging
from datetime import UTC, datetime
from decimal import Decimal
from io import BytesIO
from uuid import uuid4

import pyarrow.parquet as pq

from ride_analytics.gold.business_metrics import (
    aggregate_business_metrics,
    build_city_performance,
    build_customer_analytics,
)
from ride_analytics.gold.daily_metrics import (
    build_daily_ride_kpis,
    build_revenue_analytics,
)
from ride_analytics.gold.operational_metrics import (
    aggregate_ride_usage,
    build_driver_performance,
    build_vehicle_utilization,
)
from ride_analytics.gold.source_loader import load_gold_sources
from ride_analytics.storage.minio_client import (
    get_bucket_name,
    get_minio_client,
)

logger = logging.getLogger(__name__)


def build_gold_datasets(sources):
    """Generate all six Gold datasets."""

    rides = sources["rides"]
    payments = sources["payments"]

    driver_metrics, vehicle_metrics = aggregate_ride_usage(rides)

    (
        customer_rides,
        city_rides,
        customer_payments,
        city_payments,
    ) = aggregate_business_metrics(rides, payments)

    return {
        "daily_ride_kpis": build_daily_ride_kpis(rides),
        "revenue_analytics": build_revenue_analytics(payments),
        "driver_performance": build_driver_performance(
            sources["drivers"],
            driver_metrics,
        ),
        "vehicle_utilization": build_vehicle_utilization(
            sources["vehicles"],
            vehicle_metrics,
        ),
        "customer_analytics": build_customer_analytics(
            sources["customers"],
            customer_rides,
            customer_payments,
        ),
        "city_performance": build_city_performance(
            sources["cities"],
            city_rides,
            city_payments,
        ),
    }


def sum_column(table, column, initial=0):
    """Sum a numeric Arrow column."""

    return sum(table[column].to_pylist(), initial)


def validate_gold_datasets(sources, gold):
    """Reconcile Gold metrics against the source Silver snapshot."""

    ride_count = sources["rides"].num_rows

    successful_payments = 0
    source_revenue = Decimal("0")

    payment_columns = sources["payments"].select(["payment_status", "amount"])

    for batch in payment_columns.to_batches(max_chunksize=10000):
        for row in batch.to_pylist():
            if row["payment_status"] == "SUCCESS":
                if row["amount"] is None:
                    raise ValueError("Successful payment has no amount.")

                successful_payments += 1
                source_revenue += row["amount"]

    expected_rows = {
        "driver_performance": sources["drivers"].num_rows,
        "vehicle_utilization": sources["vehicles"].num_rows,
        "customer_analytics": sources["customers"].num_rows,
        "city_performance": sources["cities"].num_rows,
    }

    for name, expected in expected_rows.items():
        actual = gold[name].num_rows

        if actual != expected:
            raise ValueError(f"{name}: expected {expected} rows, got {actual}.")

    ride_checks = [
        ("daily_ride_kpis", "total_rides"),
        ("driver_performance", "assigned_rides"),
        ("vehicle_utilization", "assigned_rides"),
        ("customer_analytics", "total_rides"),
        ("city_performance", "total_rides"),
    ]

    for name, column in ride_checks:
        actual = sum_column(gold[name], column)

        if actual != ride_count:
            raise ValueError(f"{name}: expected {ride_count} rides, got {actual}.")

    payment_checks = [
        "revenue_analytics",
        "customer_analytics",
        "city_performance",
    ]

    for name in payment_checks:
        actual = sum_column(
            gold[name],
            "successful_payments",
        )

        if actual != successful_payments:
            raise ValueError(f"{name}: payment count mismatch.")

    revenue_checks = [
        ("revenue_analytics", "collected_revenue"),
        ("customer_analytics", "total_spending"),
        ("city_performance", "collected_revenue"),
    ]

    for name, column in revenue_checks:
        actual = sum_column(
            gold[name],
            column,
            Decimal("0"),
        )

        if actual != source_revenue:
            raise ValueError(f"{name}: revenue mismatch.")

    return {
        "total_rides": ride_count,
        "successful_payments": successful_payments,
        "collected_revenue": str(source_revenue),
        "gold_dataset_count": len(gold),
        "total_gold_rows": sum(table.num_rows for table in gold.values()),
    }


def upload_parquet(client, bucket, object_name, table):
    """Upload an Arrow table as a compressed Parquet object."""

    buffer = BytesIO()

    pq.write_table(
        table,
        buffer,
        compression="snappy",
    )

    size = buffer.tell()
    buffer.seek(0)

    client.put_object(
        bucket,
        object_name,
        buffer,
        length=size,
        content_type="application/octet-stream",
    )

    return size


def verify_uploaded_parquet(client, bucket, object_name, expected):
    """Read the uploaded Parquet object and verify its contents."""

    response = client.get_object(bucket, object_name)

    try:
        uploaded = pq.read_table(BytesIO(response.read()))
    finally:
        response.close()
        response.release_conn()

    if uploaded.num_rows != expected.num_rows:
        raise ValueError(f"Uploaded row count mismatch: {object_name}")

    if not uploaded.equals(expected, check_metadata=False):
        raise ValueError(f"Uploaded content mismatch: {object_name}")


def run_gold_publication():
    """Publish a new Gold version and write its manifest last."""

    started_at = datetime.now(UTC)

    run_id = started_at.strftime("%Y%m%dT%H%M%SZ") + "_" + uuid4().hex[:8]

    prefix = f"gold/analytics/{run_id}"

    client = get_minio_client()
    bucket = get_bucket_name()

    sources, silver_manifest, city_manifest = load_gold_sources()

    gold = build_gold_datasets(sources)

    validation = validate_gold_datasets(sources, gold)

    logger.info("Gold business validation passed.")

    entries = {}

    for name, table in gold.items():
        object_name = f"{prefix}/{name}.parquet"

        size = upload_parquet(
            client,
            bucket,
            object_name,
            table,
        )

        verify_uploaded_parquet(
            client,
            bucket,
            object_name,
            table,
        )

        entries[name] = {
            "gold_object": object_name,
            "row_count": table.num_rows,
            "size_bytes": size,
        }

        logger.info(
            "Published and verified %s | rows=%s",
            name,
            table.num_rows,
        )

    manifest_path = f"{prefix}/manifest.json"

    manifest = {
        "gold_run_id": run_id,
        "status": "completed",
        "started_at": started_at.isoformat(),
        "completed_at": datetime.now(UTC).isoformat(),
        "source_silver_manifest": silver_manifest,
        "source_city_manifest": city_manifest,
        "validation": validation,
        "tables": entries,
    }

    from ride_analytics.ingestion.silver_processing import upload_json

    upload_json(
        client,
        bucket,
        manifest_path,
        manifest,
    )

    logger.info("Gold manifest published: %s", manifest_path)

    return manifest
