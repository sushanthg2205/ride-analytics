"""Apply completed Bronze CDC batches to versioned Silver datasets."""

import json
import logging
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from ride_analytics.cdc.baseline import PIPELINE_NAME
from ride_analytics.cdc.old_record_validation import (
    validate_previous_record,
)
from ride_analytics.database.connection import get_connection
from ride_analytics.ingestion import silver_processing as validation
from ride_analytics.storage.minio_client import (
    get_bucket_name,
    get_minio_client,
)

logger = logging.getLogger(__name__)

SILVER_PIPELINE_NAME = f"{PIPELINE_NAME}_silver"
PROCESSING_LOCK_ID = 72401934

TABLES = (
    "customers",
    "drivers",
    "vehicles",
    "rides",
    "payments",
)

QUARANTINE_SCHEMA = pa.schema(
    [
        pa.field("cdc_id", pa.int64()),
        pa.field("table_name", pa.string()),
        pa.field("operation", pa.string()),
        pa.field("record_id", pa.string()),
        pa.field("rejection_reasons", pa.string()),
        pa.field("original_record", pa.string()),
        pa.field("silver_run_id", pa.string()),
    ]
)


def read_json_object(client, bucket, object_name):
    response = client.get_object(bucket, object_name)
    try:
        return json.loads(response.read().decode("utf-8"))
    finally:
        response.close()
        response.release_conn()


def read_parquet_object(client, bucket, object_name):
    response = client.get_object(bucket, object_name)
    try:
        return pq.read_table(BytesIO(response.read()))
    finally:
        response.close()
        response.release_conn()


def initialize_tables(connection):
    """Ensure Silver CDC tracking tables exist."""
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


def get_or_create_batch(connection):
    """Resume a pending Silver batch or plan the oldest unacknowledged batch."""
    pending = connection.execute(
        """
        SELECT run_id, event_ids, manifest_path
        FROM public.cdc_silver_batches
        WHERE pipeline_name = %s
          AND completed_at IS NULL
        ORDER BY created_at
        LIMIT 1
        """,
        (SILVER_PIPELINE_NAME,),
    ).fetchone()

    if pending:
        return pending[0], list(pending[1]), pending[2]

    source = connection.execute(
        """
        SELECT
            b.run_id,
            b.event_ids,
            b.manifest_path
        FROM public.cdc_ingestion_batches b
        WHERE b.completed_at IS NOT NULL
          AND EXISTS (
              SELECT 1
              FROM unnest(b.event_ids) AS event_id
              LEFT JOIN public.cdc_silver_event_acknowledgements a
                ON a.pipeline_name = %s
               AND a.cdc_id = event_id
              WHERE a.cdc_id IS NULL
          )
        ORDER BY b.created_at
        LIMIT 1
        """,
        (SILVER_PIPELINE_NAME,),
    ).fetchone()

    if source is None:
        return None

    source_run_id, source_event_ids, source_manifest = source

    unacknowledged = connection.execute(
        """
        SELECT event_id
        FROM unnest(%s::BIGINT[]) AS event_id
        WHERE NOT EXISTS (
            SELECT 1
            FROM public.cdc_silver_event_acknowledgements a
            WHERE a.pipeline_name = %s
              AND a.cdc_id = event_id
        )
        ORDER BY event_id
        """,
        (list(source_event_ids), SILVER_PIPELINE_NAME),
    ).fetchall()

    event_ids = [row[0] for row in unacknowledged]

    if not event_ids:
        return None

    run_id = f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_{uuid4().hex[:8]}"

    manifest_path = f"silver/cdc/incremental/{run_id}/manifest.json"

    connection.execute(
        """
        INSERT INTO public.cdc_silver_batches (
            run_id,
            pipeline_name,
            event_ids,
            manifest_path
        )
        VALUES (%s, %s, %s, %s)
        """,
        (
            run_id,
            SILVER_PIPELINE_NAME,
            event_ids,
            manifest_path,
        ),
    )

    logger.info(
        "Planned Silver batch %s from Bronze batch %s (%s events)",
        run_id,
        source_run_id,
        len(event_ids),
    )

    return run_id, event_ids, manifest_path


def get_previous_manifest(client, bucket, connection):
    """Get the latest published Silver snapshot manifest."""
    previous = connection.execute(
        """
        SELECT manifest_path
        FROM public.cdc_silver_batches
        WHERE pipeline_name = %s
          AND completed_at IS NOT NULL
        ORDER BY completed_at DESC
        LIMIT 1
        """,
        (SILVER_PIPELINE_NAME,),
    ).fetchone()

    if previous:
        return read_json_object(client, bucket, previous[0])

    baseline = connection.execute(
        """
        SELECT manifest_path, baseline_status
        FROM public.cdc_silver_pipeline_state
        WHERE pipeline_name = %s
        """,
        (SILVER_PIPELINE_NAME,),
    ).fetchone()

    if baseline is None or baseline[1] != "completed":
        raise RuntimeError("Completed Silver baseline is required.")

    return read_json_object(client, bucket, baseline[0])


def load_current_state(client, bucket, manifest):
    """Load the latest full Silver snapshots into primary-key dictionaries."""
    states = {}
    schemas = {}

    for table_name in TABLES:
        entry = manifest["tables"][table_name]
        object_name = entry["silver_object"]

        table = read_parquet_object(client, bucket, object_name)

        primary_key = validation.PRIMARY_KEYS[table_name]
        records = table.to_pylist()

        state = {}

        for record in records:
            key = record.get(primary_key)

            if key is None:
                raise RuntimeError(f"{table_name} contains a null primary key.")

            if key in state:
                raise RuntimeError(f"{table_name} contains duplicate key {key}.")

            state[key] = record

        states[table_name] = state
        schemas[table_name] = table.schema

        logger.info(
            "Loaded %s | rows=%s",
            table_name,
            len(state),
        )

    return states, schemas


def build_accepted_keys(states):
    return {table_name: set(records.keys()) for table_name, records in states.items()}


def validate_event_record(record, table_name, accepted_keys):
    """Convert and validate a new CDC record."""
    converted, errors = validation.convert_record(
        record,
        table_name,
    )

    errors.extend(
        validation.validate_required_fields(
            converted,
            table_name,
        )
    )

    errors.extend(
        validation.validate_relationships(
            converted,
            table_name,
            accepted_keys,
        )
    )

    errors.extend(
        validation.validate_business_rules(
            converted,
            table_name,
        )
    )

    return converted, errors


def find_referencing_children(states, parent_table, parent_key):
    """Find child rows that would become orphans after a parent deletion."""
    primary_key = validation.PRIMARY_KEYS[parent_table]
    references = []

    for child_table in TABLES:
        for column, referenced_table, referenced_column in validation.FOREIGN_KEYS[
            child_table
        ]:
            if referenced_table != parent_table or referenced_column != primary_key:
                continue

            for child_id, child_record in states[child_table].items():
                if child_record.get(column) == parent_key:
                    references.append(
                        {
                            "table": child_table,
                            "column": column,
                            "record_id": child_id,
                        }
                    )

    return references


def add_quarantine(
    quarantine,
    event,
    errors,
    payload,
    silver_run_id,
):
    quarantine.append(
        {
            "cdc_id": event["cdc_id"],
            "table_name": event["table_name"],
            "operation": event["operation"],
            "record_id": str(event["record_id"]),
            "rejection_reasons": json.dumps(errors),
            "original_record": json.dumps(payload, default=str),
            "silver_run_id": silver_run_id,
        }
    )


def apply_events(
    events,
    states,
    silver_run_id,
    processed_at,
):
    """Apply ordered CDC events and collect rejected events."""
    quarantine = []
    accepted_events = 0

    for event in sorted(events, key=lambda item: item["cdc_id"]):
        table_name = event["table_name"]
        operation = event["operation"]
        record_id = event["record_id"]

        if table_name not in TABLES:
            add_quarantine(
                quarantine,
                event,
                ["unsupported_table"],
                event.get("new_data") or event.get("old_data"),
                silver_run_id,
            )
            continue

        state = states[table_name]
        primary_key = validation.PRIMARY_KEYS[table_name]

        if operation not in ("INSERT", "UPDATE", "DELETE"):
            add_quarantine(
                quarantine,
                event,
                ["unsupported_operation"],
                event.get("new_data") or event.get("old_data"),
                silver_run_id,
            )
            continue

        if operation == "DELETE":
            if record_id not in state:
                add_quarantine(
                    quarantine,
                    event,
                    ["delete_target_not_found"],
                    event.get("old_data"),
                    silver_run_id,
                )
                continue

            consistency_errors = validate_previous_record(
                event,
                state[record_id],
                table_name,
            )

            if consistency_errors:
                add_quarantine(
                    quarantine,
                    event,
                    consistency_errors,
                    event.get("old_data"),
                    silver_run_id,
                )
                continue

            children = find_referencing_children(
                states,
                table_name,
                record_id,
            )

            if children:
                add_quarantine(
                    quarantine,
                    event,
                    ["delete_would_create_orphans:" + json.dumps(children)],
                    event.get("old_data"),
                    silver_run_id,
                )
                continue

            del state[record_id]
            accepted_events += 1
            continue

        raw_payload = event.get("new_data")

        if not raw_payload:
            add_quarantine(
                quarantine,
                event,
                ["missing_new_data"],
                raw_payload,
                silver_run_id,
            )
            continue

        try:
            original = json.loads(raw_payload)
        except (TypeError, json.JSONDecodeError):
            add_quarantine(
                quarantine,
                event,
                ["invalid_new_data_json"],
                raw_payload,
                silver_run_id,
            )
            continue

        if not isinstance(original, dict):
            add_quarantine(
                quarantine,
                event,
                ["new_data_must_be_json_object"],
                original,
                silver_run_id,
            )
            continue

        if original.get(primary_key) != record_id:
            add_quarantine(
                quarantine,
                event,
                ["record_id_primary_key_mismatch"],
                original,
                silver_run_id,
            )
            continue

        # Reject primary-key changes before checking the target record.
        if operation == "UPDATE":
            raw_old_data = event.get("old_data")

            if raw_old_data:
                try:
                    old_record = json.loads(raw_old_data)
                except (TypeError, json.JSONDecodeError):
                    add_quarantine(
                        quarantine,
                        event,
                        ["invalid_old_data_json"],
                        raw_old_data,
                        silver_run_id,
                    )
                    continue

                if not isinstance(old_record, dict):
                    add_quarantine(
                        quarantine,
                        event,
                        ["old_data_must_be_json_object"],
                        old_record,
                        silver_run_id,
                    )
                    continue

                if old_record.get(primary_key) != record_id:
                    add_quarantine(
                        quarantine,
                        event,
                        ["update_primary_key_changed"],
                        original,
                        silver_run_id,
                    )
                    continue

        # INSERT must not overwrite an existing Silver record.
        if operation == "INSERT" and record_id in state:
            add_quarantine(
                quarantine,
                event,
                ["insert_target_already_exists"],
                original,
                silver_run_id,
            )
            continue

        # UPDATE must not create a new Silver record.
        if operation == "UPDATE" and record_id not in state:
            add_quarantine(
                quarantine,
                event,
                ["update_target_not_found"],
                original,
                silver_run_id,
            )
            continue

        if operation == "UPDATE":
            consistency_errors = validate_previous_record(
                event,
                state[record_id],
                table_name,
            )

            if consistency_errors:
                add_quarantine(
                    quarantine,
                    event,
                    consistency_errors,
                    event.get("old_data"),
                    silver_run_id,
                )
                continue

        converted, errors = validate_event_record(
            original,
            table_name,
            build_accepted_keys(states),
        )

        if errors:
            add_quarantine(
                quarantine,
                event,
                errors,
                original,
                silver_run_id,
            )
            continue

        converted["_ingestion_run_id"] = event.get("_ingestion_run_id")
        converted["_ingested_at"] = event.get("changed_at")
        converted["_source_table"] = table_name
        converted["_silver_run_id"] = silver_run_id
        converted["_silver_processed_at"] = processed_at

        state[record_id] = converted
        accepted_events += 1

    return quarantine, accepted_events


def normalize_record(record, schema):
    """Keep the existing Silver column order and types."""
    return {field.name: record.get(field.name) for field in schema}


def publish_snapshots(
    client,
    bucket,
    states,
    schemas,
    quarantine,
    silver_run_id,
    manifest_path,
    processed_at,
    total_events,
    accepted_events,
):
    """Publish all full Silver snapshots and the batch manifest."""
    report = {
        "pipeline": "incremental_silver_cdc",
        "status": "completed",
        "silver_run_id": silver_run_id,
        "processed_at": processed_at,
        "tables": {},
        "total_rows": 0,
        "total_events": total_events,
        "accepted_events": accepted_events,
        "quarantined_events": len(quarantine),
    }

    prefix = f"silver/cdc/incremental/{silver_run_id}"

    with TemporaryDirectory() as temp_dir:
        temp_path = Path(temp_dir)

        for table_name in TABLES:
            schema = schemas[table_name]

            records = [
                normalize_record(record, schema)
                for record in states[table_name].values()
            ]

            output_path = temp_path / f"{table_name}.parquet"

            output_table = pa.Table.from_pylist(
                records,
                schema=schema,
            )

            pq.write_table(
                output_table,
                output_path,
                compression="snappy",
            )

            object_name = f"{prefix}/{table_name}/data.parquet"

            client.fput_object(
                bucket,
                object_name,
                str(output_path),
                content_type="application/octet-stream",
            )
            verify_uploaded_object(client, bucket, object_name)

            report["tables"][table_name] = {
                "row_count": len(records),
                "silver_object": object_name,
            }

            report["total_rows"] += len(records)

            logger.info(
                "Published %s | rows=%s",
                table_name,
                len(records),
            )

        if quarantine:
            quarantine_path = temp_path / "quarantine.parquet"

            quarantine_table = pa.Table.from_pylist(
                quarantine,
                schema=QUARANTINE_SCHEMA,
            )

            pq.write_table(
                quarantine_table,
                quarantine_path,
                compression="snappy",
            )

            quarantine_object = f"quarantine/silver/cdc/{silver_run_id}/events.parquet"

            client.fput_object(
                bucket,
                quarantine_object,
                str(quarantine_path),
                content_type="application/octet-stream",
            )
            verify_uploaded_object(client, bucket, quarantine_object)

            report["quarantine_object"] = quarantine_object

        upload_json(
            client,
            bucket,
            manifest_path,
            report,
        )
        verify_uploaded_object(client, bucket, manifest_path)

    return report


def verify_uploaded_object(client, bucket, object_name):
    """Verify that an uploaded MinIO object exists and is not empty."""
    result = client.stat_object(bucket, object_name)

    if result.size <= 0:
        raise RuntimeError(f"Uploaded object is empty: {object_name}")

    logger.info(
        "Verified MinIO object | object=%s | size=%s",
        object_name,
        result.size,
    )


def upload_json(client, bucket, object_name, payload):
    """Upload a JSON document using the project's existing helper."""
    validation.upload_json(
        client,
        bucket,
        object_name,
        payload,
    )


def run_incremental_silver():
    """Process the oldest unacknowledged completed Bronze batch."""
    client = get_minio_client()
    bucket = get_bucket_name()

    with get_connection() as connection:
        connection.execute(
            "SELECT pg_advisory_lock(%s)",
            (PROCESSING_LOCK_ID,),
        )

        try:
            initialize_tables(connection)

            plan = get_or_create_batch(connection)
            connection.commit()

            if plan is None:
                logger.info("No unacknowledged Bronze events.")
                return None

            silver_run_id, event_ids, manifest_path = plan

            logger.info(
                "Processing Silver batch %s | events=%s",
                silver_run_id,
                len(event_ids),
            )

            previous_manifest = get_previous_manifest(
                client,
                bucket,
                connection,
            )

            states, schemas = load_current_state(
                client,
                bucket,
                previous_manifest,
            )

            bronze_batches = connection.execute(
                """
                SELECT run_id, manifest_path
                FROM public.cdc_ingestion_batches
                WHERE completed_at IS NOT NULL
                  AND event_ids && %s::BIGINT[]
                ORDER BY created_at
                """,
                (event_ids,),
            ).fetchall()

            events = []

            for bronze_run_id, bronze_manifest_path in bronze_batches:
                bronze_manifest = read_json_object(
                    client,
                    bucket,
                    bronze_manifest_path,
                )

                if bronze_manifest.get("status") != "completed":
                    raise RuntimeError(
                        f"Bronze batch {bronze_run_id} is not completed."
                    )

                event_table = read_parquet_object(
                    client,
                    bucket,
                    bronze_manifest["parquet_path"],
                )

                for event in event_table.to_pylist():
                    if event["cdc_id"] in event_ids:
                        events.append(event)

            found_ids = {event["cdc_id"] for event in events}

            if found_ids != set(event_ids):
                raise RuntimeError(
                    "Bronze event reconciliation failed. "
                    f"Expected {sorted(event_ids)}, "
                    f"found {sorted(found_ids)}."
                )

            events.sort(key=lambda item: item["cdc_id"])

            processed_at = datetime.now(UTC).isoformat()

            quarantine, accepted_events = apply_events(
                events,
                states,
                silver_run_id,
                processed_at,
            )

            published = publish_snapshots(
                client=client,
                bucket=bucket,
                states=states,
                schemas=schemas,
                quarantine=quarantine,
                silver_run_id=silver_run_id,
                manifest_path=manifest_path,
                processed_at=processed_at,
                total_events=len(events),
                accepted_events=accepted_events,
            )

            # Acknowledge events only after all output objects exist.
            connection.execute(
                """
                INSERT INTO public.cdc_silver_event_acknowledgements (
                    pipeline_name,
                    cdc_id,
                    silver_run_id
                )
                SELECT %s, event_id, %s
                FROM unnest(%s::BIGINT[]) AS event_id
                ON CONFLICT (pipeline_name, cdc_id) DO NOTHING
                """,
                (
                    SILVER_PIPELINE_NAME,
                    silver_run_id,
                    event_ids,
                ),
            )

            connection.execute(
                """
                UPDATE public.cdc_silver_batches
                SET completed_at = CURRENT_TIMESTAMP,
                    manifest_path = %s
                WHERE run_id = %s
                  AND completed_at IS NULL
                """,
                (manifest_path, silver_run_id),
            )

            connection.execute(
                """
                UPDATE public.cdc_silver_pipeline_state
                SET last_processed_cdc_id = GREATEST(
                    last_processed_cdc_id,
                    %s
                )
                WHERE pipeline_name = %s
                """,
                (max(event_ids), SILVER_PIPELINE_NAME),
            )

            connection.commit()

            logger.info(
                "Silver CDC batch completed | run=%s | accepted=%s | quarantined=%s",
                silver_run_id,
                accepted_events,
                len(quarantine),
            )

            return published

        except Exception:
            connection.rollback()
            raise

        finally:
            connection.execute(
                "SELECT pg_advisory_unlock(%s)",
                (PROCESSING_LOCK_ID,),
            )
            connection.commit()
