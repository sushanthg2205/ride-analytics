"""Independently verify published Silver CDC snapshots in MinIO."""

import json
from io import BytesIO

import pyarrow.parquet as pq

from ride_analytics.cdc.incremental_silver_processor import (
    SILVER_PIPELINE_NAME,
    TABLES,
)
from ride_analytics.database.connection import get_connection
from ride_analytics.storage.minio_client import (
    get_bucket_name,
    get_minio_client,
)

EXPECTED_EVENTS = {
    314010: {
        "operation": "INSERT",
        "customer_count": 10001,
        "total_rows": 214001,
    },
    314011: {
        "operation": "UPDATE",
        "customer_count": 10001,
        "total_rows": 214001,
    },
    314012: {
        "operation": "DELETE",
        "customer_count": 10000,
        "total_rows": 214000,
    },
}

CUSTOMER_ID = 10004


def read_object(client, bucket, object_name):
    """Read an object and release its HTTP connection."""
    response = client.get_object(bucket, object_name)

    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def read_manifest(client, bucket, object_name):
    """Read a JSON manifest from MinIO."""
    content = read_object(client, bucket, object_name)
    return json.loads(content.decode("utf-8"))


def read_parquet(client, bucket, object_name):
    """Read a published Parquet file from MinIO."""
    content = read_object(client, bucket, object_name)
    return pq.read_table(BytesIO(content))


def require(condition, message):
    """Raise an error if a verification condition fails."""
    if not condition:
        raise RuntimeError(message)


def get_test_batches():
    """Retrieve completed Silver batches for the test events."""
    with get_connection() as connection:
        rows = connection.execute(
            """
            SELECT run_id, event_ids, manifest_path
            FROM public.cdc_silver_batches
            WHERE pipeline_name = %s
              AND completed_at IS NOT NULL
              AND event_ids && %s::BIGINT[]
            ORDER BY created_at
            """,
            (
                SILVER_PIPELINE_NAME,
                list(EXPECTED_EVENTS),
            ),
        ).fetchall()

    return rows


def verify_batch(client, bucket, batch):
    """Verify one historical Silver snapshot."""
    run_id, event_ids, manifest_path = batch

    matched_ids = [event_id for event_id in event_ids if event_id in EXPECTED_EVENTS]

    require(
        len(matched_ids) == 1 and len(event_ids) == 1,
        f"Expected a single test event in batch {run_id}.",
    )

    event_id = matched_ids[0]
    expected = EXPECTED_EVENTS[event_id]

    print("\n" + "=" * 60)
    print("Silver run:", run_id)
    print("CDC event:", event_id)
    print("Operation:", expected["operation"])

    manifest = read_manifest(
        client,
        bucket,
        manifest_path,
    )

    require(
        manifest["status"] == "completed",
        "Manifest status is not completed.",
    )
    require(
        manifest["silver_run_id"] == run_id,
        "Manifest run ID mismatch.",
    )
    require(
        manifest["total_events"] == 1,
        "Expected exactly one event.",
    )
    require(
        manifest["accepted_events"] == 1,
        "Expected exactly one accepted event.",
    )
    require(
        manifest["quarantined_events"] == 0,
        "Unexpected quarantined events.",
    )

    actual_total = 0
    customer_rows = None

    for table_name in TABLES:
        entry = manifest["tables"][table_name]

        table = read_parquet(
            client,
            bucket,
            entry["silver_object"],
        )

        actual_count = table.num_rows

        require(
            actual_count == entry["row_count"],
            f"{table_name}: manifest row count mismatch.",
        )

        actual_total += actual_count

        print(f"{table_name}: {actual_count}")

        if table_name == "customers":
            customer_rows = table.to_pylist()

    require(
        actual_total == manifest["total_rows"],
        "Total rows do not match the manifest.",
    )
    require(
        actual_total == expected["total_rows"],
        "Unexpected total snapshot row count.",
    )
    require(
        customer_rows is not None,
        "Customer snapshot was not found.",
    )
    require(
        len(customer_rows) == expected["customer_count"],
        "Unexpected customer count.",
    )

    customer_ids = [row["customer_id"] for row in customer_rows]

    require(
        None not in customer_ids,
        "Null customer primary key detected.",
    )
    require(
        len(customer_ids) == len(set(customer_ids)),
        "Duplicate customer primary keys detected.",
    )

    matches = [row for row in customer_rows if row["customer_id"] == CUSTOMER_ID]

    if event_id == 314010:
        require(
            len(matches) == 1,
            "INSERT verification failed.",
        )
        print("Inserted customer:", matches[0])

    elif event_id == 314011:
        require(
            len(matches) == 1,
            "Updated customer not found.",
        )
        require(
            matches[0]["first_name"] == "CDCUpdated",
            "Updated first_name does not match.",
        )
        require(
            matches[0]["is_active"] is False,
            "Updated is_active does not match.",
        )
        print("Updated customer:", matches[0])

    elif event_id == 314012:
        require(
            len(matches) == 0,
            "Deleted customer still exists.",
        )
        print("Deleted customer is absent.")

    print("Total rows:", actual_total)
    print("Accepted events:", manifest["accepted_events"])
    print("Quarantined events:", manifest["quarantined_events"])
    print(f"{expected['operation']} verification PASSED.")

    return event_id


def main():
    client = get_minio_client()
    bucket = get_bucket_name()

    batches = get_test_batches()

    found_ids = {event_id for _, event_ids, _ in batches for event_id in event_ids}

    require(
        found_ids == set(EXPECTED_EVENTS),
        f"Missing or unexpected test events: {found_ids}",
    )

    require(
        len(batches) == len(EXPECTED_EVENTS),
        "Unexpected number of test batches.",
    )

    verified = set()

    for batch in batches:
        verified.add(verify_batch(client, bucket, batch))

    require(
        verified == set(EXPECTED_EVENTS),
        "Not all test events were verified.",
    )

    print("\n" + "=" * 60)
    print("ALL SILVER CDC SNAPSHOT CHECKS PASSED")
    print("INSERT: PASSED")
    print("UPDATE: PASSED")
    print("DELETE: PASSED")


if __name__ == "__main__":
    main()
