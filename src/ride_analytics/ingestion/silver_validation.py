"""Independently validate Silver Parquet files stored in MinIO."""

import json
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from ride_analytics.ingestion.bronze_ingestion import SOURCE_TABLES
from ride_analytics.ingestion.bronze_validation import read_manifest
from ride_analytics.ingestion.silver_processing import (
    DECIMAL_COLUMNS,
    PRIMARY_KEYS,
    REQUIRED_FIELDS,
    TIMESTAMP_COLUMNS,
)
from ride_analytics.storage.minio_client import (
    get_bucket_name,
    get_minio_client,
)

PROJECT_ROOT = Path(__file__).resolve().parents[3]


def read_silver_manifest(client, bucket, run_id):
    """Read the completed Silver manifest."""
    path = f"silver/full_load/{run_id}/manifest.json"
    response = client.get_object(bucket, path)

    try:
        return json.loads(response.read().decode("utf-8"))
    finally:
        response.close()
        response.release_conn()


def validate_table(path, table_name, run_id, expected_rows):
    """Check stored data, types, keys and metadata."""
    parquet_file = pq.ParquetFile(path)

    try:
        schema = parquet_file.schema_arrow
        columns = set(schema.names)

        metadata = {
            "_ingestion_run_id",
            "_ingested_at",
            "_source_table",
            "_silver_run_id",
            "_silver_processed_at",
        }

        required = set(REQUIRED_FIELDS[table_name]) | metadata
        required.update(TIMESTAMP_COLUMNS[table_name])
        required.update(DECIMAL_COLUMNS.get(table_name, ()))

        missing_columns = sorted(required - columns)
        type_errors = []

        for column in TIMESTAMP_COLUMNS[table_name]:
            if column in columns:
                if not pa.types.is_timestamp(schema.field(column).type):
                    type_errors.append(column)

        for column in DECIMAL_COLUMNS.get(table_name, ()):
            if column in columns:
                if not pa.types.is_decimal(schema.field(column).type):
                    type_errors.append(column)

        if missing_columns:
            return {
                "status": "FAIL",
                "missing_columns": missing_columns,
                "type_errors": type_errors,
            }

        primary_key = PRIMARY_KEYS[table_name]
        seen_keys = set()

        actual_rows = 0
        duplicate_keys = 0
        missing_required = 0
        invalid_metadata = 0

        for batch in parquet_file.iter_batches(batch_size=10_000):
            actual_rows += batch.num_rows

            for record in batch.to_pylist():
                key = record[primary_key]

                if key is not None:
                    if key in seen_keys:
                        duplicate_keys += 1
                    seen_keys.add(key)

                if any(
                    record[column] is None
                    or (isinstance(record[column], str) and not record[column].strip())
                    for column in REQUIRED_FIELDS[table_name]
                ):
                    missing_required += 1

                if (
                    record["_silver_run_id"] != run_id
                    or record["_source_table"] != table_name
                    or not record["_ingestion_run_id"]
                    or not record["_ingested_at"]
                    or not record["_silver_processed_at"]
                ):
                    invalid_metadata += 1

        passed = (
            actual_rows == expected_rows
            and duplicate_keys == 0
            and missing_required == 0
            and invalid_metadata == 0
            and not type_errors
        )

        return {
            "expected_rows": expected_rows,
            "actual_rows": actual_rows,
            "duplicate_keys": duplicate_keys,
            "missing_required_rows": missing_required,
            "invalid_metadata_rows": invalid_metadata,
            "missing_columns": missing_columns,
            "type_errors": type_errors,
            "status": "PASS" if passed else "FAIL",
        }

    finally:
        parquet_file.close()


def validate_silver_run(run_id):
    """Validate all Silver outputs and reconcile against Bronze."""
    client = get_minio_client()
    bucket = get_bucket_name()

    manifest = read_silver_manifest(client, bucket, run_id)

    if manifest.get("silver_run_id") != run_id or manifest.get("status") != "completed":
        raise ValueError("Invalid Silver manifest.")

    bronze_run_id = manifest["bronze_run_id"]
    bronze = read_manifest(client, bucket, bronze_run_id)

    if bronze.get("status") != "completed":
        raise ValueError("Bronze manifest is incomplete.")

    if set(manifest["tables"]) != set(SOURCE_TABLES):
        raise ValueError("Unexpected Silver table list.")

    if set(bronze["tables"]) != set(SOURCE_TABLES):
        raise ValueError("Unexpected Bronze table list.")

    report = {
        "silver_run_id": run_id,
        "bronze_run_id": bronze_run_id,
        "validated_at": datetime.now(UTC).isoformat(),
        "tables": {},
        "total_silver_rows": 0,
        "total_quarantine_rows": 0,
        "status": "PASS",
    }

    with TemporaryDirectory() as temp_dir:
        for table_name in SOURCE_TABLES:
            entry = manifest["tables"][table_name]

            expected_path = f"silver/full_load/{run_id}/{table_name}/data.parquet"

            if entry["silver_object"] != expected_path:
                raise ValueError(f"Unexpected Silver path: {table_name}")

            local_path = Path(temp_dir) / f"{table_name}.parquet"

            client.fget_object(
                bucket_name=bucket,
                object_name=expected_path,
                file_path=str(local_path),
            )

            result = validate_table(
                local_path,
                table_name,
                run_id,
                entry["accepted_rows"],
            )

            bronze_rows = bronze["tables"][table_name]["row_count"]

            reconciled = (
                entry["input_rows"] == bronze_rows
                and entry["accepted_rows"] + entry["rejected_rows"] == bronze_rows
            )

            quarantine_rows = 0
            quarantine_valid = True

            if entry["rejected_rows"] > 0:
                quarantine_path = (
                    f"quarantine/silver/{run_id}/{table_name}/data.parquet"
                )

                if entry["quarantine_object"] != quarantine_path:
                    raise ValueError(f"Unexpected quarantine path: {table_name}")

                local_quarantine = Path(temp_dir) / f"{table_name}_quarantine.parquet"

                client.fget_object(
                    bucket_name=bucket,
                    object_name=quarantine_path,
                    file_path=str(local_quarantine),
                )

                quarantine_file = pq.ParquetFile(local_quarantine)

                try:
                    quarantine_rows = quarantine_file.metadata.num_rows
                finally:
                    quarantine_file.close()

                quarantine_valid = quarantine_rows == entry["rejected_rows"]

                local_quarantine.unlink()

            elif entry["quarantine_object"] is not None:
                quarantine_valid = False

            result["bronze_rows"] = bronze_rows
            result["reconciled"] = reconciled
            result["quarantine_rows"] = quarantine_rows
            result["quarantine_valid"] = quarantine_valid

            if not reconciled or not quarantine_valid:
                result["status"] = "FAIL"

            if result["status"] != "PASS":
                report["status"] = "FAIL"

            report["tables"][table_name] = result
            report["total_silver_rows"] += result.get("actual_rows", 0)
            report["total_quarantine_rows"] += quarantine_rows

            local_path.unlink()

    report["total_reconciled"] = (
        report["total_silver_rows"] + report["total_quarantine_rows"]
        == bronze["total_rows"]
        and manifest["total_input_rows"] == bronze["total_rows"]
        and manifest["total_accepted_rows"] == report["total_silver_rows"]
        and manifest["total_rejected_rows"] == report["total_quarantine_rows"]
    )

    if not report["total_reconciled"]:
        report["status"] = "FAIL"

    return report


def save_validation_report(report):
    """Save the independent validation report locally."""
    directory = PROJECT_ROOT / "data" / "validation_reports"
    directory.mkdir(parents=True, exist_ok=True)

    path = directory / (f"silver_validation_{report['silver_run_id']}.json")

    path.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    return path
