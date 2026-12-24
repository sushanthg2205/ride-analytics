"""Publish incremental CDC batches to MinIO Bronze."""

import json
import logging
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from psycopg.rows import dict_row

from ride_analytics.cdc.baseline import PIPELINE_NAME
from ride_analytics.cdc.extractor import (
    acknowledge_events,
    extract_pending_events,
    initialize_acknowledgements,
)
from ride_analytics.database.connection import get_connection
from ride_analytics.storage.minio_client import (
    get_bucket_name,
    get_minio_client,
)

logger = logging.getLogger(__name__)

LOCK_ID = 72401932

EVENT_SCHEMA = pa.schema(
    [
        ("cdc_id", pa.int64()),
        ("table_name", pa.string()),
        ("operation", pa.string()),
        ("record_id", pa.int64()),
        ("old_data", pa.string()),
        ("new_data", pa.string()),
        ("changed_at", pa.string()),
        ("_ingestion_run_id", pa.string()),
    ]
)


def initialize_batch_storage(connection):
    """Create durable batch plans for crash recovery."""
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS public.cdc_ingestion_batches (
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
        CREATE UNIQUE INDEX IF NOT EXISTS
            idx_cdc_one_pending_batch
        ON public.cdc_ingestion_batches (pipeline_name)
        WHERE completed_at IS NULL
        """
    )


def get_or_create_batch(connection, batch_size):
    """Resume an unfinished batch or persist a new batch plan."""
    row = connection.execute(
        """
        SELECT run_id, event_ids, created_at
        FROM public.cdc_ingestion_batches
        WHERE pipeline_name = %s
          AND completed_at IS NULL
        """,
        (PIPELINE_NAME,),
    ).fetchone()

    if row:
        return row

    events = extract_pending_events(connection, batch_size)

    if not events:
        return None

    event_ids = [event["cdc_id"] for event in events]

    now = datetime.now(UTC)
    run_id = f"{now.strftime('%Y%m%dT%H%M%SZ')}_{uuid4().hex[:8]}"

    connection.execute(
        """
        INSERT INTO public.cdc_ingestion_batches (
            run_id, pipeline_name, event_ids, created_at
        )
        VALUES (%s, %s, %s, %s)
        """,
        (run_id, PIPELINE_NAME, event_ids, now),
    )

    return run_id, event_ids, now


def load_batch_events(connection, event_ids):
    """Load exactly the events belonging to the persisted batch."""
    with connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            """
            SELECT
                cdc_id,
                table_name,
                operation,
                record_id,
                old_data,
                new_data,
                changed_at
            FROM public.cdc_events
            WHERE cdc_id = ANY(%s)
            ORDER BY cdc_id
            """,
            (event_ids,),
        )
        events = cursor.fetchall()

    if len(events) != len(event_ids):
        raise RuntimeError("Some planned CDC events are missing.")

    return events


def write_batch_parquet(events, run_id, output_path):
    """Convert CDC events to a stable Parquet schema."""
    records = []

    for event in events:
        records.append(
            {
                "cdc_id": event["cdc_id"],
                "table_name": event["table_name"],
                "operation": event["operation"],
                "record_id": event["record_id"],
                "old_data": (
                    json.dumps(event["old_data"], sort_keys=True)
                    if event["old_data"] is not None
                    else None
                ),
                "new_data": (
                    json.dumps(event["new_data"], sort_keys=True)
                    if event["new_data"] is not None
                    else None
                ),
                "changed_at": event["changed_at"].isoformat(),
                "_ingestion_run_id": run_id,
            }
        )

    table = pa.Table.from_pylist(records, schema=EVENT_SCHEMA)

    pq.write_table(
        table,
        str(output_path),
        compression="snappy",
    )


def run_incremental_bronze(batch_size=10000):
    """Publish one batch and acknowledge it after successful upload."""
    if batch_size <= 0:
        raise ValueError("batch_size must be positive.")

    client = get_minio_client()
    bucket = get_bucket_name()

    if not client.bucket_exists(bucket):
        raise RuntimeError(f"Bucket '{bucket}' does not exist.")

    with get_connection() as connection:
        # Session-level lock remains held across commits.
        connection.execute(
            "SELECT pg_advisory_lock(%s)",
            (LOCK_ID,),
        )

        try:
            initialize_acknowledgements(connection)
            initialize_batch_storage(connection)

            batch = get_or_create_batch(connection, batch_size)

            # Persist the batch plan before uploading.
            connection.commit()

            if batch is None:
                logger.info("No pending CDC events.")
                return {
                    "status": "no_pending_events",
                    "event_count": 0,
                }

            run_id, event_ids, created_at = batch

            events = load_batch_events(connection, event_ids)

            prefix = f"bronze/incremental/{run_id}"
            parquet_path = f"{prefix}/events.parquet"
            manifest_path = f"{prefix}/manifest.json"

            manifest = {
                "pipeline": PIPELINE_NAME,
                "run_id": run_id,
                "created_at": created_at.isoformat(),
                "status": "completed",
                "event_count": len(events),
                "min_cdc_id": min(event_ids),
                "max_cdc_id": max(event_ids),
                "parquet_path": parquet_path,
                "format": "parquet",
            }

            with TemporaryDirectory() as temp_dir:
                output_path = Path(temp_dir) / "events.parquet"

                write_batch_parquet(events, run_id, output_path)

                client.fput_object(
                    bucket_name=bucket,
                    object_name=parquet_path,
                    file_path=str(output_path),
                    content_type="application/octet-stream",
                )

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

            # Acknowledge and complete the batch atomically.
            acknowledge_events(connection, event_ids, run_id)

            connection.execute(
                """
                UPDATE public.cdc_ingestion_batches
                SET completed_at = CURRENT_TIMESTAMP,
                    manifest_path = %s
                WHERE run_id = %s
                """,
                (manifest_path, run_id),
            )

            connection.commit()

            logger.info(
                "Incremental Bronze completed: %s events",
                len(events),
            )

            return manifest

        finally:
            # Clear any failed transaction before unlocking.
            connection.rollback()
            connection.execute(
                "SELECT pg_advisory_unlock(%s)",
                (LOCK_ID,),
            )
            connection.commit()
