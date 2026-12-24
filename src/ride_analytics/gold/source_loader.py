"""Load completed Silver snapshots for Gold analytics."""

import logging

import pyarrow as pa

from ride_analytics.cdc.incremental_silver_processor import (
    SILVER_PIPELINE_NAME,
    TABLES,
    read_json_object,
    read_parquet_object,
)
from ride_analytics.database.connection import get_connection
from ride_analytics.storage.minio_client import (
    get_bucket_name,
    get_minio_client,
)

logger = logging.getLogger(__name__)


def get_silver_source_paths(connection):
    """Resolve the latest completed Silver snapshot and city reference."""

    latest = connection.execute(
        """
        SELECT manifest_path
        FROM public.cdc_silver_batches
        WHERE pipeline_name = %s
          AND completed_at IS NOT NULL
          AND manifest_path IS NOT NULL
        ORDER BY completed_at DESC
        LIMIT 1
        """,
        (SILVER_PIPELINE_NAME,),
    ).fetchone()

    baseline = connection.execute(
        """
        SELECT manifest_path,
               baseline_status,
               city_reference_silver_run_id
        FROM public.cdc_silver_pipeline_state
        WHERE pipeline_name = %s
        """,
        (SILVER_PIPELINE_NAME,),
    ).fetchone()

    if baseline is None or baseline[1] != "completed":
        raise RuntimeError("Completed Silver baseline is required.")

    manifest_path = latest[0] if latest else baseline[0]
    city_run_id = baseline[2]

    if not manifest_path or not city_run_id:
        raise RuntimeError("Silver manifest or city reference is missing.")

    city_manifest_path = f"silver/full_load/{city_run_id}/manifest.json"

    return manifest_path, city_manifest_path, city_run_id


def load_gold_sources():
    """Load and validate Silver datasets for Gold processing."""

    client = get_minio_client()
    bucket = get_bucket_name()

    with get_connection() as connection:
        manifest_path, city_manifest_path, city_run_id = get_silver_source_paths(
            connection
        )

    manifest = read_json_object(client, bucket, manifest_path)
    city_manifest = read_json_object(client, bucket, city_manifest_path)

    if city_manifest.get("silver_run_id") != city_run_id:
        raise RuntimeError("City reference run ID mismatch.")

    datasets: dict[str, pa.Table] = {}

    for table_name in TABLES:
        entry = manifest["tables"][table_name]
        object_name = entry["silver_object"]

        table = read_parquet_object(client, bucket, object_name)

        if table.num_rows != entry["row_count"]:
            raise RuntimeError(f"{table_name}: Silver row count mismatch.")

        datasets[table_name] = table

        logger.info(
            "Loaded %s | rows=%s",
            table_name,
            table.num_rows,
        )

    city_entry = city_manifest["tables"]["cities"]
    cities = read_parquet_object(
        client,
        bucket,
        city_entry["silver_object"],
    )

    if cities.num_rows != city_entry["accepted_rows"]:
        raise RuntimeError("City reference row count mismatch.")

    datasets["cities"] = cities

    logger.info("Loaded cities | rows=%s", cities.num_rows)

    return datasets, manifest_path, city_manifest_path
