"""Validate a completed Bronze full-load run in MinIO."""

import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq
from psycopg import sql

from ride_analytics.database.connection import get_connection
from ride_analytics.ingestion.bronze_ingestion import SOURCE_TABLES
from ride_analytics.storage.minio_client import (
    get_bucket_name,
    get_minio_client,
)

logger = logging.getLogger(__name__)

REQUIRED_METADATA = {
    "_ingestion_run_id",
    "_ingested_at",
    "_source_table",
}

PROJECT_ROOT = Path(__file__).resolve().parents[3]


def read_manifest(client, bucket, run_id):
    """Read the completion manifest from MinIO."""
    object_name = f"bronze/full_load/{run_id}/manifest.json"

    response = client.get_object(bucket, object_name)

    try:
        return json.loads(response.read().decode("utf-8"))
    finally:
        response.close()
        response.release_conn()


def get_source_counts():
    """Read current source counts using one consistent snapshot."""
    counts = {}

    with get_connection() as connection:
        connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")

        for table_name in SOURCE_TABLES:
            query = sql.SQL("SELECT COUNT(*) FROM {}").format(
                sql.Identifier("public", table_name)
            )

            result = connection.execute(query).fetchone()
            counts[table_name] = result[0]

    return counts


def validate_bronze_run(run_id):
    """Validate stored Parquet files and compare source counts."""
    client = get_minio_client()
    bucket = get_bucket_name()

    manifest = read_manifest(client, bucket, run_id)

    if manifest.get("run_id") != run_id or manifest.get("status") != "completed":
        raise ValueError("Invalid or incomplete Bronze manifest.")

    tables = manifest.get("tables", {})

    if set(tables) != set(SOURCE_TABLES):
        raise ValueError("Manifest table list does not match sources.")

    source_counts = get_source_counts()

    report = {
        "run_id": run_id,
        "validated_at": datetime.now(UTC).isoformat(),
        "bucket": bucket,
        "tables": {},
        "total_parquet_rows": 0,
        "manifest_total_rows": manifest["total_rows"],
        "bronze_passed": True,
        "source_counts_match": True,
    }

    with TemporaryDirectory() as temp_dir:
        for table_name in SOURCE_TABLES:
            entry = tables[table_name]
            object_name = entry["object_name"]
            expected_path = f"bronze/full_load/{run_id}/{table_name}/data.parquet"

            if object_name != expected_path:
                raise ValueError(f"Unexpected object path for {table_name}")

            local_path = Path(temp_dir) / f"{table_name}.parquet"

            client.fget_object(
                bucket_name=bucket,
                object_name=object_name,
                file_path=str(local_path),
            )

            parquet_file = pq.ParquetFile(local_path)

            try:
                columns = set(parquet_file.schema_arrow.names)
                missing_metadata = sorted(REQUIRED_METADATA - columns)

                actual_rows = 0
                metadata_valid = not missing_metadata

                for batch in parquet_file.iter_batches(batch_size=10_000):
                    actual_rows += batch.num_rows

                    if not missing_metadata:
                        for record in batch.select(
                            sorted(REQUIRED_METADATA)
                        ).to_pylist():
                            if (
                                record["_ingestion_run_id"] != run_id
                                or record["_source_table"] != table_name
                                or not record["_ingested_at"]
                            ):
                                metadata_valid = False

                expected_rows = entry["row_count"]
                count_match = actual_rows == expected_rows
                source_match = actual_rows == source_counts[table_name]

                passed = count_match and metadata_valid

                report["tables"][table_name] = {
                    "manifest_rows": expected_rows,
                    "parquet_rows": actual_rows,
                    "current_source_rows": source_counts[table_name],
                    "missing_metadata": missing_metadata,
                    "metadata_valid": metadata_valid,
                    "manifest_count_match": count_match,
                    "source_count_match": source_match,
                    "status": "PASS" if passed else "FAIL",
                }

                report["total_parquet_rows"] += actual_rows
                report["bronze_passed"] &= passed
                report["source_counts_match"] &= source_match

                logger.info(
                    "%s | rows=%s | manifest=%s | source=%s | %s",
                    table_name,
                    actual_rows,
                    expected_rows,
                    source_counts[table_name],
                    "PASS" if passed else "FAIL",
                )

            finally:
                parquet_file.close()

            local_path.unlink()

    report["total_count_match"] = (
        report["total_parquet_rows"] == report["manifest_total_rows"]
    )

    report["bronze_passed"] &= report["total_count_match"]

    report["status"] = "PASS" if report["bronze_passed"] else "FAIL"

    return report


def save_validation_report(report):
    """Save the validation report locally."""
    report_dir = PROJECT_ROOT / "data" / "validation_reports"
    report_dir.mkdir(parents=True, exist_ok=True)

    report_path = report_dir / f"bronze_validation_{report['run_id']}.json"

    report_path.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    return report_path
