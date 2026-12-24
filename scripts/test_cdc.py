import sys
import uuid
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from ride_analytics.database.connection import get_connection  # noqa: E402


def main():
    email = f"cdc_test_{uuid.uuid4().hex[:12]}@rideanalytics.local"

    print("=" * 60)
    print("RIDE ANALYTICS - CDC VERIFICATION")
    print("=" * 60)

    # 1. INSERT operation
    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO customers (
                    first_name,
                    last_name,
                    email,
                    phone,
                    is_active
                )
                VALUES (%s, %s, %s, %s, %s)
                RETURNING customer_id;
                """,
                (
                    "CDC",
                    "TestCustomer",
                    email,
                    "9999999999",
                    True,
                ),
            )

            customer_id = cursor.fetchone()[0]

    print(f"\nINSERT captured for customer_id={customer_id}")

    # 2. UPDATE operation
    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE customers
                SET is_active = FALSE
                WHERE customer_id = %s;
                """,
                (customer_id,),
            )

    print(f"UPDATE executed for customer_id={customer_id}")

    # 3. DELETE operation
    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                DELETE FROM customers
                WHERE customer_id = %s;
                """,
                (customer_id,),
            )

    print(f"DELETE executed for customer_id={customer_id}")

    # 4. Verify CDC records
    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    operation,
                    record_id,
                    old_data,
                    new_data,
                    changed_at
                FROM cdc_events
                WHERE table_name = 'customers'
                  AND record_id = %s
                ORDER BY cdc_id;
                """,
                (customer_id,),
            )

            events = cursor.fetchall()

    print("\nCDC EVENTS:")
    print("-" * 60)

    for event in events:
        operation, record_id, old_data, new_data, changed_at = event

        print(f"Operation : {operation}")
        print(f"Record ID : {record_id}")
        print(f"Old data  : {old_data}")
        print(f"New data  : {new_data}")
        print(f"Changed at: {changed_at}")
        print("-" * 60)

    operations = [event[0] for event in events]

    expected = ["INSERT", "UPDATE", "DELETE"]

    if operations != expected:
        raise AssertionError(
            f"CDC verification failed. Expected {expected}, got {operations}"
        )

    print("\nSUCCESS: INSERT, UPDATE and DELETE captured correctly.")
    print("CDC VERIFICATION PASSED.")


if __name__ == "__main__":
    main()
