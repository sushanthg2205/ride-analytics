"""Initialize a consistent CDC baseline for incremental ingestion."""

import json
import logging
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from ride_analytics.database.connection import get_connection
from ride_analytics.ingestion.bronze_ingestion import export_table
from ride_analytics.storage.minio_client import (
    get_bucket_name,
    get_minio_client,
)

logger = logging.getLogger(__name__)

CDC_TABLES = (
    "customers",
    "drivers",
    "vehicles",
    "rides",
    "payments",
)

PIPELINE_NAME = "ride_analytics_cdc"


def initialize_cdc_baseline():
    """Create a consistent snapshot and persist its CDC boundary."""

    client = get_minio_client()
    bucket = get_bucket_name()

    if not client.bucket_exists(bucket):
        raise RuntimeError(f"MinIO bucket '{bucket}' does not exist.")

    now = datetime.now(UTC)

    run_id = f"{now.strftime('%Y%m%dT%H%M%SZ')}_{uuid4().hex[:8]}"

    ingested_at = now.isoformat()
    prefix = f"bronze/cdc_baseline/{run_id}"

    manifest = {
        "pipeline": PIPELINE_NAME,
        "run_id": run_id,
        "ingested_at": ingested_at,
        "format": "parquet",
        "tables": {},
        "total_rows": 0,
    }

    with get_connection() as connection:
        connection.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")

        connection.execute("SET LOCAL lock_timeout = '10s'")

        connection.execute(
            """
            SELECT pg_advisory_xact_lock(72401931)
            """
        )

        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS cdc_pipeline_state (
                pipeline_name VARCHAR(100) PRIMARY KEY,
                baseline_run_id VARCHAR(100) NOT NULL,
                baseline_cdc_id BIGINT NOT NULL,
                baseline_manifest TEXT NOT NULL,
                initialized_at TIMESTAMPTZ NOT NULL
                    DEFAULT CURRENT_TIMESTAMP
            )
            """
        )

        existing = connection.execute(
            """
            SELECT baseline_run_id, baseline_cdc_id
            FROM cdc_pipeline_state
            WHERE pipeline_name = %s
            """,
            (PIPELINE_NAME,),
        ).fetchone()

        if existing:
            raise RuntimeError(
                "CDC baseline already exists. "
                "Do not reinitialize it automatically. "
                f"Existing baseline: {existing}"
            )

        # Block source writes until the snapshot and checkpoint
        # have been created successfully.
        connection.execute(
            """
            LOCK TABLE
                public.customers,
                public.drivers,
                public.vehicles,
                public.rides,
                public.payments,
                public.cdc_events
            IN SHARE MODE
            """
        )

        boundary = connection.execute(
            """
            SELECT
                COALESCE(MAX(cdc_id), 0),
                COUNT(*)
            FROM public.cdc_events
            """
        ).fetchone()

        baseline_cdc_id, historical_events = boundary

        manifest["baseline_cdc_id"] = baseline_cdc_id
        manifest["historical_events"] = historical_events

        logger.info(
            "CDC baseline boundary: %s",
            baseline_cdc_id,
        )

        with TemporaryDirectory() as temp_dir:
            for table_name in CDC_TABLES:
                output_path = Path(temp_dir) / f"{table_name}.parquet"

                row_count = export_table(
                    connection=connection,
                    table_name=table_name,
                    output_path=output_path,
                    run_id=run_id,
                    ingested_at=ingested_at,
                )

                object_name = f"{prefix}/{table_name}/data.parquet"

                client.fput_object(
                    bucket_name=bucket,
                    object_name=object_name,
                    file_path=str(output_path),
                    content_type="application/octet-stream",
                )

                manifest["tables"][table_name] = {
                    "row_count": row_count,
                    "object_name": object_name,
                }

                manifest["total_rows"] += row_count

                logger.info(
                    "Baseline %s: %s rows",
                    table_name,
                    row_count,
                )

                output_path.unlink()

        manifest_path = f"{prefix}/manifest.json"

        manifest_bytes = json.dumps(
            manifest,
            indent=2,
        ).encode("utf-8")

        client.put_object(
            bucket_name=bucket,
            object_name=manifest_path,
            data=BytesIO(manifest_bytes),
            length=len(manifest_bytes),
            content_type="application/json",
        )

        connection.execute(
            """
            INSERT INTO cdc_pipeline_state (
                pipeline_name,
                baseline_run_id,
                baseline_cdc_id,
                baseline_manifest
            )
            VALUES (%s, %s, %s, %s)
            """,
            (
                PIPELINE_NAME,
                run_id,
                baseline_cdc_id,
                manifest_path,
            ),
        )

    # The PostgreSQL transaction has committed here.
    logger.info("CDC baseline initialized: %s", run_id)

    return manifest
