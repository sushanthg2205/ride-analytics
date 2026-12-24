"""Tests for CDC old-record consistency validation."""

import json
from datetime import datetime
from decimal import Decimal

import pytest

from ride_analytics.cdc import incremental_silver_processor as processor
from ride_analytics.cdc.old_record_validation import validate_previous_record


@pytest.fixture
def states():
    return {
        "customers": {
            1: {
                "customer_id": 1,
                "first_name": "Original",
                "city_id": 10,
                "_silver_run_id": "baseline",
            }
        },
        "drivers": {},
        "vehicles": {},
        "rides": {},
        "payments": {},
    }


def make_event(operation, old_data, new_data=None):
    return {
        "cdc_id": 314010,
        "table_name": "customers",
        "operation": operation,
        "record_id": 1,
        "old_data": json.dumps(old_data),
        "new_data": json.dumps(new_data) if new_data else None,
        "changed_at": "2026-12-23T18:00:00",
        "_ingestion_run_id": "bronze_test",
    }


def test_stale_update_is_quarantined(states):
    event = make_event(
        "UPDATE",
        {
            "customer_id": 1,
            "first_name": "Stale",
            "city_id": 10,
        },
        {
            "customer_id": 1,
            "first_name": "Updated",
            "city_id": 10,
        },
    )

    quarantine, accepted = processor.apply_events(
        [event], states, "silver_test", "2026-12-23T18:05:00"
    )

    assert accepted == 0
    assert len(quarantine) == 1
    assert "old_data_mismatch:first_name" in json.loads(
        quarantine[0]["rejection_reasons"]
    )
    assert states["customers"][1]["first_name"] == "Original"


def test_stale_delete_is_quarantined(states):
    event = make_event(
        "DELETE",
        {
            "customer_id": 1,
            "first_name": "Stale",
            "city_id": 10,
        },
    )

    quarantine, accepted = processor.apply_events(
        [event], states, "silver_test", "2026-12-23T18:05:00"
    )

    assert accepted == 0
    assert len(quarantine) == 1
    assert 1 in states["customers"]


def test_matching_delete_is_accepted(states):
    event = make_event(
        "DELETE",
        {
            "customer_id": 1,
            "first_name": "Original",
            "city_id": 10,
        },
    )

    quarantine, accepted = processor.apply_events(
        [event], states, "silver_test", "2026-12-23T18:05:00"
    )

    assert accepted == 1
    assert quarantine == []
    assert 1 not in states["customers"]


def test_timestamp_and_decimal_conversion():
    current = {
        "driver_id": 1,
        "rating": Decimal("4.500000"),
        "joined_at": datetime(2026, 12, 23, 12, 0),
        "_silver_run_id": "baseline",
    }

    event = {
        "record_id": 1,
        "old_data": json.dumps(
            {
                "driver_id": 1,
                "rating": 4.5,
                "joined_at": "2026-12-23T12:00:00",
            }
        ),
    }

    assert validate_previous_record(event, current, "drivers") == []


def test_missing_old_data_is_rejected(states):
    event = {
        "record_id": 1,
        "old_data": None,
    }

    errors = validate_previous_record(event, states["customers"][1], "customers")

    assert errors == ["missing_old_data"]


def test_missing_business_column_is_rejected(states):
    event = {
        "record_id": 1,
        "old_data": json.dumps(
            {
                "customer_id": 1,
                "first_name": "Original",
            }
        ),
    }

    errors = validate_previous_record(event, states["customers"][1], "customers")

    assert errors == ["old_data_columns_mismatch"]
