"""Validate and transform Bronze full-load data into Silver Parquet."""

import json
import logging
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from ride_analytics.ingestion.bronze_ingestion import SOURCE_TABLES
from ride_analytics.ingestion.bronze_validation import read_manifest
from ride_analytics.storage.minio_client import (
    get_bucket_name,
    get_minio_client,
)

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[3]

PROCESSING_ORDER = (
    "cities",
    "customers",
    "drivers",
    "vehicles",
    "rides",
    "payments",
    "ride_events",
)

PRIMARY_KEYS = {
    "cities": "city_id",
    "customers": "customer_id",
    "drivers": "driver_id",
    "vehicles": "vehicle_id",
    "rides": "ride_id",
    "payments": "payment_id",
    "ride_events": "event_id",
}

REQUIRED_FIELDS = {
    "cities": (
        "city_id",
        "city_name",
        "state_name",
        "country",
        "created_at",
    ),
    "customers": (
        "customer_id",
        "first_name",
        "last_name",
        "email",
        "registration_date",
        "is_active",
        "created_at",
    ),
    "drivers": (
        "driver_id",
        "first_name",
        "last_name",
        "email",
        "phone",
        "license_number",
        "is_active",
        "joined_at",
    ),
    "vehicles": (
        "vehicle_id",
        "driver_id",
        "registration_number",
        "vehicle_type",
        "created_at",
    ),
    "rides": (
        "ride_id",
        "customer_id",
        "city_id",
        "pickup_location",
        "dropoff_location",
        "booking_time",
        "fare_amount",
        "ride_status",
        "updated_at",
    ),
    "payments": (
        "payment_id",
        "ride_id",
        "customer_id",
        "amount",
        "payment_method",
        "payment_status",
        "created_at",
    ),
    "ride_events": (
        "event_id",
        "ride_id",
        "event_type",
        "event_timestamp",
        "created_at",
    ),
}

# Each tuple contains: child column, parent table, parent primary key.
FOREIGN_KEYS = {
    "cities": (),
    "customers": (("city_id", "cities", "city_id"),),
    "drivers": (("city_id", "cities", "city_id"),),
    "vehicles": (("driver_id", "drivers", "driver_id"),),
    "rides": (
        ("customer_id", "customers", "customer_id"),
        ("driver_id", "drivers", "driver_id"),
        ("vehicle_id", "vehicles", "vehicle_id"),
        ("city_id", "cities", "city_id"),
    ),
    "payments": (
        ("ride_id", "rides", "ride_id"),
        ("customer_id", "customers", "customer_id"),
    ),
    "ride_events": (("ride_id", "rides", "ride_id"),),
}

TIMESTAMP_COLUMNS = {
    "cities": ("created_at",),
    "customers": ("registration_date", "created_at"),
    "drivers": ("joined_at",),
    "vehicles": ("created_at",),
    "rides": (
        "booking_time",
        "pickup_time",
        "dropoff_time",
        "updated_at",
    ),
    "payments": ("payment_time", "created_at"),
    "ride_events": ("event_timestamp", "created_at"),
}

DECIMAL_COLUMNS = {
    "drivers": ("rating",),
    "rides": (
        "pickup_latitude",
        "pickup_longitude",
        "dropoff_latitude",
        "dropoff_longitude",
        "distance_km",
        "fare_amount",
        "surge_multiplier",
    ),
    "payments": ("amount",),
}

RIDE_STATUSES = {
    "BOOKED",
    "DRIVER_ASSIGNED",
    "IN_PROGRESS",
    "COMPLETED",
    "CANCELLED",
}

DECIMAL_TYPE = pa.decimal128(20, 6)
DECIMAL_SCALE = Decimal("0.000001")

QUARANTINE_SCHEMA = pa.schema(
    [
        pa.field("source_table", pa.string()),
        pa.field("record_id", pa.string()),
        pa.field("rejection_reasons", pa.string()),
        pa.field("original_record", pa.string()),
        pa.field("silver_run_id", pa.string()),
    ]
)


def upload_json(client, bucket, object_name, payload):
    """Upload a JSON document to MinIO."""
    data = json.dumps(payload, indent=2, default=str).encode("utf-8")

    client.put_object(
        bucket_name=bucket,
        object_name=object_name,
        data=BytesIO(data),
        length=len(data),
        content_type="application/json",
    )


def build_silver_schema(bronze_schema, table_name):
    """Replace string representations with typed Arrow columns."""
    timestamp_columns = set(TIMESTAMP_COLUMNS[table_name])
    decimal_columns = set(DECIMAL_COLUMNS.get(table_name, ()))

    fields = []

    for field in bronze_schema:
        if field.name in timestamp_columns:
            fields.append(pa.field(field.name, pa.timestamp("us")))
        elif field.name in decimal_columns:
            fields.append(pa.field(field.name, DECIMAL_TYPE))
        else:
            fields.append(field)

    fields.extend(
        [
            pa.field("_silver_run_id", pa.string()),
            pa.field("_silver_processed_at", pa.string()),
        ]
    )

    return pa.schema(fields)


def convert_record(record, table_name):
    """Convert timestamp and decimal fields; collect conversion errors."""
    converted = record.copy()
    errors = []

    for column in TIMESTAMP_COLUMNS[table_name]:
        value = record.get(column)

        if value is None:
            continue

        try:
            converted[column] = datetime.fromisoformat(str(value))
        except (ValueError, TypeError):
            errors.append(f"invalid_timestamp:{column}")

    for column in DECIMAL_COLUMNS.get(table_name, ()):
        value = record.get(column)

        if value is None:
            continue

        try:
            number = Decimal(str(value))

            if not number.is_finite():
                raise ValueError("Non-finite decimal")

            number = number.quantize(DECIMAL_SCALE)

            if abs(number) >= Decimal("100000000000000"):
                raise ValueError("Decimal exceeds supported precision")

            converted[column] = number

        except (InvalidOperation, ValueError, TypeError):
            errors.append(f"invalid_decimal:{column}")

    return converted, errors


def validate_required_fields(record, table_name):
    """Check mandatory fields for null or blank values."""
    errors = []

    for column in REQUIRED_FIELDS[table_name]:
        value = record.get(column)

        if value is None:
            errors.append(f"missing_required:{column}")
        elif isinstance(value, str) and not value.strip():
            errors.append(f"blank_required:{column}")

    return errors


def validate_relationships(record, table_name, accepted_keys):
    """Validate foreign keys against accepted parent records."""
    errors = []

    for column, parent_table, _ in FOREIGN_KEYS[table_name]:
        value = record.get(column)

        if value is None:
            continue

        if value not in accepted_keys[parent_table]:
            errors.append(f"orphan_foreign_key:{column}")

    return errors


def validate_business_rules(record, table_name):
    """Apply basic business validation without changing source values."""
    errors = []

    if table_name == "rides":
        status = record.get("ride_status")

        if status not in RIDE_STATUSES:
            errors.append("invalid_ride_status")

        fare = record.get("fare_amount")

        if isinstance(fare, Decimal) and fare < 0:
            errors.append("negative_fare")

        distance = record.get("distance_km")

        if isinstance(distance, Decimal) and distance < 0:
            errors.append("negative_distance")

        surge = record.get("surge_multiplier")

        if isinstance(surge, Decimal) and surge <= 0:
            errors.append("invalid_surge_multiplier")

        booking = record.get("booking_time")
        pickup = record.get("pickup_time")
        dropoff = record.get("dropoff_time")

        if isinstance(booking, datetime) and isinstance(pickup, datetime):
            if pickup < booking:
                errors.append("pickup_before_booking")

        if isinstance(pickup, datetime) and isinstance(dropoff, datetime):
            if dropoff < pickup:
                errors.append("dropoff_before_pickup")

    if table_name == "payments":
        amount = record.get("amount")

        if isinstance(amount, Decimal) and amount < 0:
            errors.append("negative_payment_amount")

    if table_name == "drivers":
        rating = record.get("rating")

        if isinstance(rating, Decimal) and not 0 <= rating <= 5:
            errors.append("invalid_driver_rating")

    return errors


def process_table(
    table_name,
    bronze_path,
    silver_path,
    quarantine_path,
    silver_run_id,
    processed_at,
    accepted_keys,
):
    """Process one Bronze table in batches."""
    primary_key = PRIMARY_KEYS[table_name]
    seen_keys = set()

    input_rows = 0
    accepted_rows = 0
    rejected_rows = 0

    parquet_file = pq.ParquetFile(bronze_path)

    try:
        schema = build_silver_schema(
            parquet_file.schema_arrow,
            table_name,
        )

        required_columns = set(REQUIRED_FIELDS[table_name])
        required_columns.update(TIMESTAMP_COLUMNS[table_name])
        required_columns.update(DECIMAL_COLUMNS.get(table_name, ()))

        missing_columns = required_columns - set(parquet_file.schema_arrow.names)

        if missing_columns:
            raise ValueError(f"{table_name}: missing columns {sorted(missing_columns)}")

        with (
            pq.ParquetWriter(
                silver_path, schema, compression="snappy"
            ) as silver_writer,
            pq.ParquetWriter(
                quarantine_path, QUARANTINE_SCHEMA, compression="snappy"
            ) as quarantine_writer,
        ):
            for batch in parquet_file.iter_batches(batch_size=10_000):
                clean_records = []
                rejected_records = []

                for original in batch.to_pylist():
                    input_rows += 1

                    record, errors = convert_record(original, table_name)

                    errors.extend(validate_required_fields(record, table_name))

                    errors.extend(
                        validate_relationships(record, table_name, accepted_keys)
                    )

                    errors.extend(validate_business_rules(record, table_name))

                    key = record.get(primary_key)

                    if key is not None and key in seen_keys:
                        errors.append(f"duplicate_primary_key:{primary_key}")

                    if errors:
                        rejected_rows += 1

                        rejected_records.append(
                            {
                                "source_table": table_name,
                                "record_id": str(key) if key is not None else None,
                                "rejection_reasons": json.dumps(errors),
                                "original_record": json.dumps(original, default=str),
                                "silver_run_id": silver_run_id,
                            }
                        )

                        continue

                    seen_keys.add(key)

                    record["_silver_run_id"] = silver_run_id
                    record["_silver_processed_at"] = processed_at

                    clean_records.append(record)
                    accepted_rows += 1

                if clean_records:
                    silver_writer.write_table(
                        pa.Table.from_pylist(clean_records, schema=schema)
                    )

                if rejected_records:
                    quarantine_writer.write_table(
                        pa.Table.from_pylist(
                            rejected_records,
                            schema=QUARANTINE_SCHEMA,
                        )
                    )

    finally:
        parquet_file.close()

    accepted_keys[table_name] = seen_keys

    if input_rows != accepted_rows + rejected_rows:
        raise RuntimeError(f"Row reconciliation failed: {table_name}")

    return {
        "input_rows": input_rows,
        "accepted_rows": accepted_rows,
        "rejected_rows": rejected_rows,
        "quality_percentage": (
            round(accepted_rows / input_rows * 100, 2) if input_rows else 100.0
        ),
    }


def save_local_report(report):
    """Save a local copy of the Silver quality report."""
    report_dir = PROJECT_ROOT / "data" / "validation_reports"
    report_dir.mkdir(parents=True, exist_ok=True)

    report_path = report_dir / f"silver_quality_{report['silver_run_id']}.json"

    report_path.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    return report_path


def run_silver_processing(bronze_run_id):
    """Process a completed Bronze run and publish Silver outputs."""
    client = get_minio_client()
    bucket = get_bucket_name()

    manifest = read_manifest(client, bucket, bronze_run_id)

    if manifest.get("run_id") != bronze_run_id or manifest.get("status") != "completed":
        raise ValueError("Invalid or incomplete Bronze manifest.")

    if set(manifest.get("tables", {})) != set(SOURCE_TABLES):
        raise ValueError("Unexpected Bronze table list.")

    now = datetime.now(UTC)
    silver_run_id = f"{now.strftime('%Y%m%dT%H%M%SZ')}_{uuid4().hex[:8]}"
    processed_at = now.isoformat()

    silver_prefix = f"silver/full_load/{silver_run_id}"
    quarantine_prefix = f"quarantine/silver/{silver_run_id}"

    report = {
        "pipeline": "silver_full_load",
        "silver_run_id": silver_run_id,
        "bronze_run_id": bronze_run_id,
        "processed_at": processed_at,
        "status": "completed",
        "tables": {},
        "total_input_rows": 0,
        "total_accepted_rows": 0,
        "total_rejected_rows": 0,
    }

    accepted_keys = {}

    logger.info("Starting Silver processing: %s", silver_run_id)

    with TemporaryDirectory() as temp_dir:
        for table_name in PROCESSING_ORDER:
            entry = manifest["tables"][table_name]

            expected_path = (
                f"bronze/full_load/{bronze_run_id}/{table_name}/data.parquet"
            )

            if entry["object_name"] != expected_path:
                raise ValueError(f"Unexpected Bronze path: {table_name}")

            bronze_path = Path(temp_dir) / f"{table_name}_bronze.parquet"
            silver_path = Path(temp_dir) / f"{table_name}_silver.parquet"
            quarantine_path = Path(temp_dir) / f"{table_name}_quarantine.parquet"

            client.fget_object(
                bucket_name=bucket,
                object_name=expected_path,
                file_path=str(bronze_path),
            )

            result = process_table(
                table_name=table_name,
                bronze_path=bronze_path,
                silver_path=silver_path,
                quarantine_path=quarantine_path,
                silver_run_id=silver_run_id,
                processed_at=processed_at,
                accepted_keys=accepted_keys,
            )

            if result["input_rows"] != entry["row_count"]:
                raise RuntimeError(f"Bronze count mismatch: {table_name}")

            silver_object = f"{silver_prefix}/{table_name}/data.parquet"

            client.fput_object(
                bucket_name=bucket,
                object_name=silver_object,
                file_path=str(silver_path),
                content_type="application/octet-stream",
            )

            quarantine_object = None

            if result["rejected_rows"] > 0:
                quarantine_object = f"{quarantine_prefix}/{table_name}/data.parquet"

                client.fput_object(
                    bucket_name=bucket,
                    object_name=quarantine_object,
                    file_path=str(quarantine_path),
                    content_type="application/octet-stream",
                )

            result["silver_object"] = silver_object
            result["quarantine_object"] = quarantine_object

            report["tables"][table_name] = result
            report["total_input_rows"] += result["input_rows"]
            report["total_accepted_rows"] += result["accepted_rows"]
            report["total_rejected_rows"] += result["rejected_rows"]

            logger.info(
                "%s | input=%s | accepted=%s | rejected=%s",
                table_name,
                result["input_rows"],
                result["accepted_rows"],
                result["rejected_rows"],
            )

            bronze_path.unlink()
            silver_path.unlink()
            quarantine_path.unlink()

    if report["total_input_rows"] != manifest["total_rows"]:
        raise RuntimeError("Total Bronze row count mismatch.")

    if (
        report["total_accepted_rows"] + report["total_rejected_rows"]
        != report["total_input_rows"]
    ):
        raise RuntimeError("Total Silver reconciliation failed.")

    total = report["total_input_rows"]

    report["quality_percentage"] = (
        round(report["total_accepted_rows"] / total * 100, 2) if total else 100.0
    )

    upload_json(
        client,
        bucket,
        f"{quarantine_prefix}/quality_report.json",
        report,
    )

    upload_json(
        client,
        bucket,
        f"{silver_prefix}/manifest.json",
        report,
    )

    report_path = save_local_report(report)

    logger.info("Silver processing completed: %s", silver_run_id)
    logger.info("Local quality report: %s", report_path)

    return report
