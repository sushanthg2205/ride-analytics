"""Inspect CDC baseline and incremental Bronze inputs."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from ride_analytics.cdc.baseline import CDC_TABLES, PIPELINE_NAME
from ride_analytics.database.connection import get_connection
from ride_analytics.storage.minio_client import (
    get_bucket_name,
    get_minio_client,
)


def main():
    client = get_minio_client()
    bucket = get_bucket_name()

    with get_connection() as connection:
        baseline = connection.execute(
            """
            SELECT baseline_run_id, baseline_cdc_id, baseline_manifest
            FROM public.cdc_pipeline_state
            WHERE pipeline_name = %s
            """,
            (PIPELINE_NAME,),
        ).fetchone()

        if baseline is None:
            raise RuntimeError("CDC baseline is not initialized.")

        batch = connection.execute(
            """
            SELECT run_id, manifest_path
            FROM public.cdc_ingestion_batches
            WHERE pipeline_name = %s
              AND completed_at IS NOT NULL
            ORDER BY created_at DESC
            LIMIT 1
            """,
            (PIPELINE_NAME,),
        ).fetchone()

    baseline_run_id, boundary, manifest_path = baseline

    print("\n=== CDC BASELINE ===")
    print("Run ID:", baseline_run_id)
    print("Boundary:", boundary)

    response = client.get_object(bucket, manifest_path)

    try:
        manifest = json.loads(response.read().decode("utf-8"))
    finally:
        response.close()
        response.release_conn()

    with TemporaryDirectory() as temp_dir:
        for table_name in CDC_TABLES:
            entry = manifest["tables"][table_name]
            local_path = Path(temp_dir) / f"{table_name}.parquet"

            client.fget_object(
                bucket_name=bucket,
                object_name=entry["object_name"],
                file_path=str(local_path),
            )

            parquet_file = pq.ParquetFile(local_path)

            try:
                print(f"\n=== {table_name.upper()} ===")
                print("Manifest rows:", entry["row_count"])
                print("Parquet rows:", parquet_file.metadata.num_rows)
                print(parquet_file.schema_arrow)
            finally:
                parquet_file.close()

        if batch is None:
            print("\nNo completed incremental Bronze batch.")
            return

        run_id, batch_manifest_path = batch

        print("\n=== LATEST INCREMENTAL BRONZE ===")
        print("Run ID:", run_id)

        response = client.get_object(bucket, batch_manifest_path)

        try:
            batch_manifest = json.loads(response.read().decode("utf-8"))
        finally:
            response.close()
            response.release_conn()

        local_path = Path(temp_dir) / "events.parquet"

        client.fget_object(
            bucket_name=bucket,
            object_name=batch_manifest["parquet_path"],
            file_path=str(local_path),
        )

        parquet_file = pq.ParquetFile(local_path)

        try:
            print("Event rows:", parquet_file.metadata.num_rows)
            print(parquet_file.schema_arrow)

            print("\n=== EVENT STRUCTURE ===")

            for batch in parquet_file.iter_batches(batch_size=5):
                for event in batch.to_pylist():
                    print(
                        json.dumps(
                            {
                                "cdc_id": event["cdc_id"],
                                "table_name": event["table_name"],
                                "operation": event["operation"],
                                "record_id": event["record_id"],
                                "old_data_keys": (
                                    list(json.loads(event["old_data"]))
                                    if event["old_data"]
                                    else None
                                ),
                                "new_data_keys": (
                                    list(json.loads(event["new_data"]))
                                    if event["new_data"]
                                    else None
                                ),
                            },
                            indent=2,
                        )
                    )
                break
        finally:
            parquet_file.close()


if __name__ == "__main__":
    main()
