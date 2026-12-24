"""Regression tests for incremental Silver CDC conflicts."""

import json

import pytest

from ride_analytics.cdc import incremental_silver_processor as processor


@pytest.fixture
def states():
    return {
        "customers": {
            1: {
                "customer_id": 1,
                "first_name": "Original",
                "city_id": 10,
            }
        },
        "drivers": {},
        "vehicles": {},
        "rides": {},
        "payments": {},
    }


@pytest.fixture
def isolated_validation(monkeypatch):
    """Test CDC conflict handling independently of business rules."""
    monkeypatch.setattr(
        processor,
        "build_accepted_keys",
        lambda states: {},
    )

    monkeypatch.setattr(
        processor,
        "validate_event_record",
        lambda record, table_name, accepted_keys: (
            record.copy(),
            [],
        ),
    )


def make_event(operation, record_id, old_data=None, new_data=None):
    return {
        "cdc_id": 314010,
        "table_name": "customers",
        "operation": operation,
        "record_id": record_id,
        "old_data": json.dumps(old_data) if old_data else None,
        "new_data": json.dumps(new_data) if new_data else None,
        "changed_at": "2026-12-23T18:00:00",
        "_ingestion_run_id": "bronze_test",
    }


def apply(events, states):
    return processor.apply_events(
        events=events,
        states=states,
        silver_run_id="silver_test",
        processed_at="2026-12-23T18:05:00",
    )


def test_insert_existing_key_is_quarantined(
    states,
    isolated_validation,
):
    event = make_event(
        operation="INSERT",
        record_id=1,
        new_data={
            "customer_id": 1,
            "first_name": "Duplicate",
            "city_id": 10,
        },
    )

    quarantine, accepted = apply([event], states)

    assert accepted == 0
    assert len(quarantine) == 1
    assert json.loads(quarantine[0]["rejection_reasons"]) == [
        "insert_target_already_exists"
    ]
    assert states["customers"][1]["first_name"] == "Original"


def test_update_missing_key_is_quarantined(
    states,
    isolated_validation,
):
    event = make_event(
        operation="UPDATE",
        record_id=999,
        old_data={
            "customer_id": 999,
            "first_name": "Before",
        },
        new_data={
            "customer_id": 999,
            "first_name": "After",
            "city_id": 10,
        },
    )

    quarantine, accepted = apply([event], states)

    assert accepted == 0
    assert len(quarantine) == 1
    assert json.loads(quarantine[0]["rejection_reasons"]) == ["update_target_not_found"]
    assert 999 not in states["customers"]


def test_primary_key_change_is_quarantined(
    states,
    isolated_validation,
):
    event = make_event(
        operation="UPDATE",
        record_id=2,
        old_data={
            "customer_id": 1,
            "first_name": "Original",
            "city_id": 10,
        },
        new_data={
            "customer_id": 2,
            "first_name": "Original",
            "city_id": 10,
        },
    )

    quarantine, accepted = apply([event], states)

    assert accepted == 0
    assert len(quarantine) == 1
    assert json.loads(quarantine[0]["rejection_reasons"]) == [
        "update_primary_key_changed"
    ]
    assert 1 in states["customers"]
    assert 2 not in states["customers"]


def test_invalid_old_data_is_quarantined(
    states,
    isolated_validation,
):
    event = make_event(
        operation="UPDATE",
        record_id=1,
        new_data={
            "customer_id": 1,
            "first_name": "Updated",
            "city_id": 10,
        },
    )

    event["old_data"] = "{invalid"

    quarantine, accepted = apply([event], states)

    assert accepted == 0
    assert len(quarantine) == 1
    assert json.loads(quarantine[0]["rejection_reasons"]) == ["invalid_old_data_json"]
    assert states["customers"][1]["first_name"] == "Original"


def test_old_data_must_be_object(
    states,
    isolated_validation,
):
    event = make_event(
        operation="UPDATE",
        record_id=1,
        new_data={
            "customer_id": 1,
            "first_name": "Updated",
            "city_id": 10,
        },
    )

    event["old_data"] = json.dumps(["invalid"])

    quarantine, accepted = apply([event], states)

    assert accepted == 0
    assert len(quarantine) == 1
    assert json.loads(quarantine[0]["rejection_reasons"]) == [
        "old_data_must_be_json_object"
    ]
    assert states["customers"][1]["first_name"] == "Original"
