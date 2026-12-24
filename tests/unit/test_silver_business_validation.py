"""Unit tests for Silver business validation."""

import pyarrow as pa
import pyarrow.parquet as pq

from ride_analytics.ingestion.silver_business_validation import (
    validate_business_rules,
)


def write_tables(tmp_path, rides, vehicles, payments, events):
    """Create isolated local Parquet fixtures."""
    tables = {
        "rides": rides,
        "vehicles": vehicles,
        "payments": payments,
        "ride_events": events,
    }

    paths = {}

    for name, records in tables.items():
        path = tmp_path / f"{name}.parquet"
        pq.write_table(pa.Table.from_pylist(records), path)
        paths[name] = path

    return paths


def sample_data():
    """Return one valid completed ride."""
    from datetime import datetime
    from decimal import Decimal

    return {
        "rides": [
            {
                "ride_id": 1,
                "customer_id": 10,
                "driver_id": 20,
                "vehicle_id": 30,
                "ride_status": "COMPLETED",
                "fare_amount": Decimal("150.00"),
                "booking_time": datetime(2026, 1, 1, 10, 0),
            }
        ],
        "vehicles": [
            {
                "vehicle_id": 30,
                "driver_id": 20,
            }
        ],
        "payments": [
            {
                "ride_id": 1,
                "customer_id": 10,
                "amount": Decimal("150.00"),
                "payment_status": "SUCCESS",
            }
        ],
        "events": [
            {
                "ride_id": 1,
                "event_type": "RIDE_BOOKED",
                "event_timestamp": datetime(2026, 1, 1, 10, 0),
            },
            {
                "ride_id": 1,
                "event_type": "DRIVER_ASSIGNED",
                "event_timestamp": datetime(2026, 1, 1, 10, 5),
            },
            {
                "ride_id": 1,
                "event_type": "RIDE_STARTED",
                "event_timestamp": datetime(2026, 1, 1, 10, 10),
            },
            {
                "ride_id": 1,
                "event_type": "RIDE_COMPLETED",
                "event_timestamp": datetime(2026, 1, 1, 10, 30),
            },
        ],
    }


def test_valid_business_data(tmp_path):
    data = sample_data()
    paths = write_tables(tmp_path, **data)

    result = validate_business_rules(paths)

    assert result["total_rides"] == 1
    assert result["total_payments"] == 1
    assert result["total_ride_events"] == 4
    assert all(count == 0 for count in result["violations"].values())


def test_payment_customer_mismatch(tmp_path):
    data = sample_data()
    data["payments"][0]["customer_id"] = 999

    paths = write_tables(tmp_path, **data)
    result = validate_business_rules(paths)

    assert result["violations"]["payment_customer_mismatches"] == 1


def test_payment_amount_mismatch(tmp_path):
    from decimal import Decimal

    data = sample_data()
    data["payments"][0]["amount"] = Decimal("200.00")

    paths = write_tables(tmp_path, **data)
    result = validate_business_rules(paths)

    assert result["violations"]["payment_amount_mismatches"] == 1


def test_vehicle_driver_mismatch(tmp_path):
    data = sample_data()
    data["vehicles"][0]["driver_id"] = 999

    paths = write_tables(tmp_path, **data)
    result = validate_business_rules(paths)

    assert result["violations"]["vehicle_driver_mismatches"] == 1


def test_missing_booking_event(tmp_path):
    data = sample_data()
    data["events"] = data["events"][1:]

    paths = write_tables(tmp_path, **data)
    result = validate_business_rules(paths)

    assert result["violations"]["rides_missing_booking_event"] == 1


def test_missing_completion_event(tmp_path):
    data = sample_data()
    data["events"] = data["events"][:-1]

    paths = write_tables(tmp_path, **data)
    result = validate_business_rules(paths)

    assert result["violations"]["rides_missing_completion_event"] == 1


def test_unexpected_completion_event(tmp_path):
    data = sample_data()
    data["rides"][0]["ride_status"] = "BOOKED"

    paths = write_tables(tmp_path, **data)
    result = validate_business_rules(paths)

    assert result["violations"]["unexpected_completion_events"] == 1


def test_missing_cancellation_event(tmp_path):
    data = sample_data()
    data["rides"][0]["ride_status"] = "CANCELLED"
    data["events"] = data["events"][:-1]

    paths = write_tables(tmp_path, **data)
    result = validate_business_rules(paths)

    assert result["violations"]["rides_missing_cancellation_event"] == 1


def test_multiple_payments(tmp_path):
    data = sample_data()
    data["payments"].append(data["payments"][0].copy())

    paths = write_tables(tmp_path, **data)
    result = validate_business_rules(paths)

    assert result["violations"]["rides_with_multiple_payments"] == 1


def test_event_timestamp_order(tmp_path):
    from datetime import datetime

    data = sample_data()
    data["events"][2]["event_timestamp"] = datetime(2026, 1, 1, 10, 1)

    paths = write_tables(tmp_path, **data)
    result = validate_business_rules(paths)

    assert result["violations"]["rides_with_event_time_order_errors"] == 1


def test_event_before_booking(tmp_path):
    from datetime import datetime

    data = sample_data()
    data["events"][0]["event_timestamp"] = datetime(2026, 1, 1, 9, 59)

    paths = write_tables(tmp_path, **data)
    result = validate_business_rules(paths)

    assert result["violations"]["rides_with_events_before_booking"] == 1
