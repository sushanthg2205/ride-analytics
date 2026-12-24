"""Full-load operational PostgreSQL tables into MinIO Bronze storage."""

import json
import logging
from datetime import UTC, date, datetime, time
from decimal import Decimal
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from psycopg import sql

from ride_analytics.database.connection import get_connection
from ride_analytics.storage.minio_client import (
    get_bucket_name,
    get_minio_client,
)

logger = logging.getLogger(__name__)

SOURCE_TABLES = (
    "cities",
    "customers",
    "drivers",
    "vehicles",
    "rides",
    "payments",
    "ride_events",
)

BATCH_SIZE = 10_000

POSTGRES_TO_ARROW = {
    16: pa.bool_(),
    20: pa.int64(),
    21: pa.int16(),
    23: pa.int32(),
    700: pa.float32(),
    701: pa.float64(),
}


def convert_value(value):
    """Convert PostgreSQL values into Parquet-compatible values."""
    if value is None:
        return None

    if isinstance(value, (datetime, date, time)):
        return value.isoformat()

    if isinstance(value, (Decimal, UUID)):
        return str(value)

    if isinstance(value, (dict, list)):
        return json.dumps(value, default=str)

    if isinstance(value, (bytes, memoryview)):
        return bytes(value).hex()

    return value


def build_arrow_schema(description):
    """Build a stable schema, including nullable columns."""
    fields = []

    for column in description:
        arrow_type = POSTGRES_TO_ARROW.get(
            column.type_code,
            pa.string(),
        )

        fields.append(pa.field(column.name, arrow_type))

    fields.extend(
        [
            pa.field("_ingestion_run_id", pa.string()),
            pa.field("_ingested_at", pa.string()),
            pa.field("_source_table", pa.string()),
        ]
    )

    return pa.schema(fields)


def export_table(
    connection,
    table_name: str,
    output_path: Path,
    run_id: str,
    ingested_at: str,
) -> int:
    """Export one source table to a local Parquet file."""
    row_count = 0

    query = sql.SQL("SELECT * FROM {}").format(sql.Identifier("public", table_name))

    with connection.cursor(name=f"bronze_{table_name}") as cursor:
        cursor.execute(query)

        schema = build_arrow_schema(cursor.description)

        with pq.ParquetWriter(
            str(output_path),
            schema,
            compression="snappy",
        ) as writer:
            while True:
                rows = cursor.fetchmany(BATCH_SIZE)

                if not rows:
                    break

                records = []

                for row in rows:
                    record = {}

                    for field, value in zip(schema, row, strict=False):
                        converted = convert_value(value)

                        if (
                            converted is not None
                            and pa.types.is_string(field.type)
                            and not isinstance(converted, str)
                        ):
                            converted = str(converted)

                        record[field.name] = converted

                    record["_ingestion_run_id"] = run_id
                    record["_ingested_at"] = ingested_at
                    record["_source_table"] = table_name

                    records.append(record)

                batch = pa.Table.from_pylist(
                    records,
                    schema=schema,
                )

                writer.write_table(batch)
                row_count += len(records)

    return row_count


def run_bronze_full_load():
    """Extract a consistent snapshot and publish it to MinIO."""
    client = get_minio_client()
    bucket = get_bucket_name()

    if not client.bucket_exists(bucket):
        raise RuntimeError(
            f"Bucket '{bucket}' does not exist. "
            "Run scripts/initialize_storage.py first."
        )

    now = datetime.now(UTC)

    run_id = f"{now.strftime('%Y%m%dT%H%M%SZ')}_{uuid4().hex[:8]}"

    ingested_at = now.isoformat()
    prefix = f"bronze/full_load/{run_id}"

    manifest = {
        "pipeline": "bronze_full_load",
        "run_id": run_id,
        "ingested_at": ingested_at,
        "source": "postgresql",
        "storage": "minio",
        "format": "parquet",
        "status": "completed",
        "tables": {},
        "total_rows": 0,
    }

    logger.info("Starting Bronze full load: %s", run_id)

    with TemporaryDirectory() as temp_dir:
        with get_connection() as connection:
            connection.execute(
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
            )

            for table_name in SOURCE_TABLES:
                logger.info("Extracting %s", table_name)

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
                    "Uploaded %s: %s rows",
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

    logger.info(
        "Bronze full load completed: %s rows",
        manifest["total_rows"],
    )

    return manifest
