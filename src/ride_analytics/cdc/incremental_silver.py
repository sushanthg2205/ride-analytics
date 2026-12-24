"""Build and persist the Silver baseline for the CDC pipeline."""

import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow.parquet as pq

from ride_analytics.cdc.baseline import CDC_TABLES, PIPELINE_NAME
from ride_analytics.database.connection import get_connection
from ride_analytics.ingestion.silver_processing import (
    process_table,
    save_local_report,
    upload_json,
)
from ride_analytics.storage.minio_client import (
    get_bucket_name,
    get_minio_client,
)

logger = logging.getLogger(__name__)

SILVER_PIPELINE_NAME = f"{PIPELINE_NAME}_silver"
BASELINE_LOCK_ID = 72401933

TABLE_PROCESSING_ORDER = (
    "customers",
    "drivers",
    "vehicles",
    "rides",
    "payments",
)

EXPECTED_BASELINE_ROWS = 214000


def read_json_object(client, bucket, object_name):
    """Read and decode a JSON object from MinIO."""
    response = client.get_object(bucket, object_name)

    try:
        return json.loads(response.read().decode("utf-8"))
    finally:
        response.close()
        response.release_conn()


def initialize_silver_storage(connection):
    """Create durable Silver baseline and event tracking tables."""
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS public.cdc_silver_pipeline_state (
            pipeline_name VARCHAR(100) PRIMARY KEY,
            source_baseline_run_id VARCHAR(100) NOT NULL,
            source_baseline_cdc_id BIGINT NOT NULL,
            silver_baseline_run_id VARCHAR(100) NOT NULL,
            city_reference_silver_run_id VARCHAR(100) NOT NULL,
            baseline_status VARCHAR(30) NOT NULL,
            manifest_path TEXT NOT NULL,
            last_processed_cdc_id BIGINT NOT NULL DEFAULT 0,
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            completed_at TIMESTAMPTZ
        )
        """
    )

    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS public.cdc_silver_event_acknowledgements (
            pipeline_name VARCHAR(100) NOT NULL,
            cdc_id BIGINT NOT NULL,
            silver_run_id VARCHAR(100) NOT NULL,
            acknowledged_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (pipeline_name, cdc_id)
        )
        """
    )

    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS public.cdc_silver_batches (
            run_id VARCHAR(100) PRIMARY KEY,
            pipeline_name VARCHAR(100) NOT NULL,
            event_ids BIGINT[] NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            completed_at TIMESTAMPTZ,
            manifest_path TEXT
        )
        """
    )

    connection.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_cdc_silver_one_pending_batch
        ON public.cdc_silver_batches (pipeline_name)
        WHERE completed_at IS NULL
        """
    )


def get_or_create_baseline_plan(
    connection,
    source_baseline_run_id,
    source_baseline_cdc_id,
    city_reference_silver_run_id,
):
    """Persist a baseline run ID before writing any Silver objects."""
    existing = connection.execute(
        """
        SELECT
            source_baseline_run_id,
            source_baseline_cdc_id,
            silver_baseline_run_id,
            city_reference_silver_run_id,
            baseline_status,
            manifest_path
        FROM public.cdc_silver_pipeline_state
        WHERE pipeline_name = %s
        """,
        (SILVER_PIPELINE_NAME,),
    ).fetchone()

    if existing:
        (
            saved_source_run_id,
            saved_source_cdc_id,
            silver_run_id,
            saved_city_run_id,
            status,
            manifest_path,
        ) = existing

        if (
            saved_source_run_id != source_baseline_run_id
            or saved_source_cdc_id != source_baseline_cdc_id
            or saved_city_run_id != city_reference_silver_run_id
        ):
            raise RuntimeError(
                "An existing Silver baseline references different source inputs. "
                "Do not overwrite it automatically."
            )

        return silver_run_id, status, manifest_path

    now = datetime.now(UTC)
    silver_run_id = f"{now.strftime('%Y%m%dT%H%M%SZ')}_{uuid4().hex[:8]}"
    manifest_path = f"silver/cdc/baseline/{silver_run_id}/manifest.json"

    connection.execute(
        """
        INSERT INTO public.cdc_silver_pipeline_state (
            pipeline_name,
            source_baseline_run_id,
            source_baseline_cdc_id,
            silver_baseline_run_id,
            city_reference_silver_run_id,
            baseline_status,
            manifest_path,
            last_processed_cdc_id
        )
        VALUES (%s, %s, %s, %s, %s, 'pending', %s, %s)
        """,
        (
            SILVER_PIPELINE_NAME,
            source_baseline_run_id,
            source_baseline_cdc_id,
            silver_run_id,
            city_reference_silver_run_id,
            manifest_path,
            source_baseline_cdc_id,
        ),
    )

    return silver_run_id, "pending", manifest_path


def load_source_manifests(
    client,
    bucket,
    source_baseline_run_id,
    city_reference_silver_run_id,
    source_baseline_cdc_id,
):
    """Load and verify the source CDC and city Silver manifests."""
    baseline_manifest_path = (
        f"bronze/cdc_baseline/{source_baseline_run_id}/manifest.json"
    )
    baseline_manifest = read_json_object(
        client,
        bucket,
        baseline_manifest_path,
    )

    if baseline_manifest.get("run_id") != source_baseline_run_id:
        raise ValueError("CDC baseline manifest run ID mismatch.")

    if baseline_manifest.get("baseline_cdc_id") != source_baseline_cdc_id:
        raise ValueError("CDC baseline boundary mismatch.")

    if set(baseline_manifest.get("tables", {})) != set(CDC_TABLES):
        raise ValueError("CDC baseline contains an unexpected table list.")

    city_manifest_path = (
        f"silver/full_load/{city_reference_silver_run_id}/manifest.json"
    )
    city_manifest = read_json_object(
        client,
        bucket,
        city_manifest_path,
    )

    if city_manifest.get("silver_run_id") != city_reference_silver_run_id:
        raise ValueError("City Silver manifest run ID mismatch.")

    city_entry = city_manifest.get("tables", {}).get("cities")

    if not city_entry:
        raise ValueError("City Silver manifest has no cities table.")

    if city_entry.get("accepted_rows") != 15:
        raise ValueError("Expected exactly 15 accepted city records.")

    expected_city_object = (
        f"silver/full_load/{city_reference_silver_run_id}/cities/data.parquet"
    )

    if city_entry.get("silver_object") != expected_city_object:
        raise ValueError("Unexpected city Silver object path.")

    return baseline_manifest, city_manifest, expected_city_object


def load_city_reference(client, bucket, city_object, output_path):
    """Load validated city records and return their primary keys."""
    client.fget_object(
        bucket_name=bucket,
        object_name=city_object,
        file_path=str(output_path),
    )

    table = pq.read_table(output_path)

    if table.num_rows != 15:
        raise ValueError("City reference must contain exactly 15 rows.")

    if "city_id" not in table.column_names:
        raise ValueError("City reference is missing city_id.")

    city_ids = table.column("city_id").to_pylist()

    if any(city_id is None for city_id in city_ids):
        raise ValueError("City reference contains a null city_id.")

    if len(set(city_ids)) != 15:
        raise ValueError("City reference contains duplicate city IDs.")

    return set(city_ids)


def publish_silver_baseline(
    client,
    bucket,
    source_baseline_run_id,
    source_baseline_cdc_id,
    silver_run_id,
    manifest_path,
    city_reference_silver_run_id,
    baseline_manifest,
    city_object,
):
    """Validate and publish the five CDC-managed Silver baseline tables."""
    now = datetime.now(UTC)
    processed_at = now.isoformat()

    silver_prefix = f"silver/cdc/baseline/{silver_run_id}"
    quarantine_prefix = f"quarantine/silver/cdc/{silver_run_id}"

    report = {
        "pipeline": "silver_cdc_baseline",
        "status": "completed",
        "silver_run_id": silver_run_id,
        "source_baseline_run_id": source_baseline_run_id,
        "source_baseline_cdc_id": source_baseline_cdc_id,
        "city_reference_silver_run_id": city_reference_silver_run_id,
        "city_reference_object": city_object,
        "processed_at": processed_at,
        "tables": {},
        "total_input_rows": 0,
        "total_accepted_rows": 0,
        "total_rejected_rows": 0,
    }

    accepted_keys = {}

    with TemporaryDirectory() as temp_dir:
        temp_path = Path(temp_dir)

        city_path = temp_path / "cities.parquet"
        accepted_keys["cities"] = load_city_reference(
            client,
            bucket,
            city_object,
            city_path,
        )

        for table_name in TABLE_PROCESSING_ORDER:
            entry = baseline_manifest["tables"][table_name]

            expected_object = (
                f"bronze/cdc_baseline/{source_baseline_run_id}/"
                f"{table_name}/data.parquet"
            )

            if entry.get("object_name") != expected_object:
                raise ValueError(f"Unexpected CDC baseline object for {table_name}.")

            expected_rows = entry.get("row_count")

            if not isinstance(expected_rows, int) or expected_rows < 0:
                raise ValueError(f"Invalid baseline row count for {table_name}.")

            bronze_path = temp_path / f"{table_name}_bronze.parquet"
            silver_path = temp_path / f"{table_name}_silver.parquet"
            quarantine_path = temp_path / f"{table_name}_quarantine.parquet"

            client.fget_object(
                bucket_name=bucket,
                object_name=expected_object,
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

            if result["input_rows"] != expected_rows:
                raise RuntimeError(f"Baseline row count mismatch for {table_name}.")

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

    if report["total_input_rows"] != baseline_manifest["total_rows"]:
        raise RuntimeError("CDC baseline total row count mismatch.")

    if report["total_input_rows"] != EXPECTED_BASELINE_ROWS:
        raise RuntimeError(
            f"Expected 214,000 CDC baseline rows; found {report['total_input_rows']}."
        )

    if (
        report["total_accepted_rows"] + report["total_rejected_rows"]
        != report["total_input_rows"]
    ):
        raise RuntimeError("Silver baseline row reconciliation failed.")

    report["quality_percentage"] = round(
        report["total_accepted_rows"] / report["total_input_rows"] * 100,
        2,
    )

    report["manifest_path"] = manifest_path

    upload_json(
        client,
        bucket,
        f"{quarantine_prefix}/quality_report.json",
        report,
    )

    upload_json(
        client,
        bucket,
        manifest_path,
        report,
    )

    save_local_report(report)

    return report


def run_incremental_silver_baseline(
    city_reference_silver_run_id="20261223T141253Z_4c72ffed",
):
    """Create or resume the CDC Silver baseline."""
    client = get_minio_client()
    bucket = get_bucket_name()

    if not client.bucket_exists(bucket):
        raise RuntimeError(f"MinIO bucket '{bucket}' does not exist.")

    with get_connection() as connection:
        connection.execute(
            "SELECT pg_advisory_lock(%s)",
            (BASELINE_LOCK_ID,),
        )

        try:
            initialize_silver_storage(connection)

            source_state = connection.execute(
                """
                SELECT baseline_run_id, baseline_cdc_id
                FROM public.cdc_pipeline_state
                WHERE pipeline_name = %s
                """,
                (PIPELINE_NAME,),
            ).fetchone()

            if source_state is None:
                raise RuntimeError("CDC source baseline is not initialized.")

            source_baseline_run_id, source_baseline_cdc_id = source_state

            silver_run_id, status, manifest_path = get_or_create_baseline_plan(
                connection,
                source_baseline_run_id,
                source_baseline_cdc_id,
                city_reference_silver_run_id,
            )

            connection.commit()

            if status == "completed":
                return read_json_object(client, bucket, manifest_path)

            (
                baseline_manifest,
                _city_manifest,
                city_object,
            ) = load_source_manifests(
                client,
                bucket,
                source_baseline_run_id,
                city_reference_silver_run_id,
                source_baseline_cdc_id,
            )

            report = publish_silver_baseline(
                client=client,
                bucket=bucket,
                source_baseline_run_id=source_baseline_run_id,
                source_baseline_cdc_id=source_baseline_cdc_id,
                silver_run_id=silver_run_id,
                manifest_path=manifest_path,
                city_reference_silver_run_id=city_reference_silver_run_id,
                baseline_manifest=baseline_manifest,
                city_object=city_object,
            )

            connection.execute(
                """
                UPDATE public.cdc_silver_pipeline_state
                SET baseline_status = 'completed',
                    completed_at = CURRENT_TIMESTAMP,
                    last_processed_cdc_id = source_baseline_cdc_id
                WHERE pipeline_name = %s
                  AND silver_baseline_run_id = %s
                  AND baseline_status = 'pending'
                """,
                (SILVER_PIPELINE_NAME, silver_run_id),
            )

            connection.commit()

            logger.info(
                "Incremental Silver baseline completed: %s",
                silver_run_id,
            )

            return report

        finally:
            connection.rollback()
            connection.execute(
                "SELECT pg_advisory_unlock(%s)",
                (BASELINE_LOCK_ID,),
            )
            connection.commit()
