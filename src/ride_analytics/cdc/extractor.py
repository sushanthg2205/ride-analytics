"""Extract unacknowledged CDC events from PostgreSQL."""

from psycopg.rows import dict_row

from ride_analytics.cdc.baseline import (
    CDC_TABLES,
    PIPELINE_NAME,
)


def initialize_acknowledgements(connection):
    """Create durable event acknowledgement storage."""
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS public.cdc_event_acknowledgements (
            pipeline_name VARCHAR(100) NOT NULL,
            cdc_id BIGINT NOT NULL,
            ingestion_run_id VARCHAR(100) NOT NULL,
            acknowledged_at TIMESTAMPTZ NOT NULL
                DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (pipeline_name, cdc_id)
        )
        """
    )


def acquire_pipeline_lock(connection):
    """Prevent simultaneous incremental ingestion runs."""
    connection.execute(
        "SELECT pg_advisory_xact_lock(%s)",
        (72401932,),
    )


def get_baseline_cdc_id(connection) -> int:
    """Read the initialized baseline boundary."""
    row = connection.execute(
        """
        SELECT baseline_cdc_id
        FROM public.cdc_pipeline_state
        WHERE pipeline_name = %s
        """,
        (PIPELINE_NAME,),
    ).fetchone()

    if row is None:
        raise RuntimeError("CDC baseline is not initialized.")

    return row[0]


def extract_pending_events(
    connection,
    batch_size: int = 10000,
) -> list[dict]:
    """Read committed events that have not been acknowledged."""
    if batch_size <= 0:
        raise ValueError("batch_size must be positive.")

    baseline_id = get_baseline_cdc_id(connection)

    with connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            """
            SELECT
                e.cdc_id,
                e.table_name,
                e.operation,
                e.record_id,
                e.old_data,
                e.new_data,
                e.changed_at
            FROM public.cdc_events AS e
            WHERE e.cdc_id > %s
              AND e.table_name = ANY(%s)
              AND NOT EXISTS (
                  SELECT 1
                  FROM public.cdc_event_acknowledgements AS a
                  WHERE a.pipeline_name = %s
                    AND a.cdc_id = e.cdc_id
              )
            ORDER BY e.cdc_id
            LIMIT %s
            """,
            (
                baseline_id,
                list(CDC_TABLES),
                PIPELINE_NAME,
                batch_size,
            ),
        )

        return cursor.fetchall()


def acknowledge_events(
    connection,
    event_ids: list[int],
    run_id: str,
):
    """Acknowledge only events successfully published to Bronze."""
    if not event_ids:
        return

    with connection.cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO public.cdc_event_acknowledgements (
                pipeline_name,
                cdc_id,
                ingestion_run_id
            )
            VALUES (%s, %s, %s)
            ON CONFLICT (pipeline_name, cdc_id)
            DO NOTHING
            """,
            [(PIPELINE_NAME, event_id, run_id) for event_id in event_ids],
        )
