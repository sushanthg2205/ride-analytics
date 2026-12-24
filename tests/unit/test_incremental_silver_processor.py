"""Unit tests for incremental Silver CDC processing."""

import json

import pytest

from ride_analytics.cdc import incremental_silver_processor as processor


@pytest.fixture
def states():
    """Create isolated in-memory Silver table states."""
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
def event_factory():
    """Create a CDC event without accessing external services."""

    def create_event(
        cdc_id=100,
        table_name="customers",
        operation="INSERT",
        record_id=2,
        new_data=None,
        old_data=None,
    ):
        return {
            "cdc_id": cdc_id,
            "table_name": table_name,
            "operation": operation,
            "record_id": record_id,
            "new_data": new_data,
            "old_data": old_data,
            "changed_at": "2026-12-23T17:00:00",
            "_ingestion_run_id": "bronze_test_run",
        }

    return create_event


@pytest.fixture
def isolated_validation(monkeypatch):
    """Isolate event application from record validation."""
    monkeypatch.setattr(
        processor,
        "build_accepted_keys",
        lambda states: {},
    )
    monkeypatch.setattr(
        processor,
        "validate_event_record",
        lambda record, table_name, accepted_keys: (record.copy(), []),
    )


def apply(events, states):
    """Apply events using fixed test metadata."""
    return processor.apply_events(
        events=events,
        states=states,
        silver_run_id="silver_test_run",
        processed_at="2026-12-23T17:05:00",
    )


def test_insert_customer(states, event_factory, isolated_validation):
    event = event_factory(
        new_data=json.dumps(
            {
                "customer_id": 2,
                "first_name": "New",
                "city_id": 10,
            }
        )
    )

    quarantine, accepted = apply([event], states)

    assert accepted == 1
    assert quarantine == []
    assert states["customers"][2]["first_name"] == "New"
    assert states["customers"][2]["_silver_run_id"] == "silver_test_run"
    assert states["customers"][2]["_source_table"] == "customers"


def test_update_customer(states, event_factory, isolated_validation):
    event = event_factory(
        operation="UPDATE",
        record_id=1,
        old_data=json.dumps(states["customers"][1]),
        new_data=json.dumps(
            {
                "customer_id": 1,
                "first_name": "Updated",
                "city_id": 10,
            }
        ),
    )

    quarantine, accepted = apply([event], states)

    assert accepted == 1
    assert quarantine == []
    assert states["customers"][1]["first_name"] == "Updated"
    assert len(states["customers"]) == 1


def test_delete_customer(states, event_factory):
    event = event_factory(
        operation="DELETE",
        record_id=1,
        old_data=json.dumps(states["customers"][1]),
    )

    quarantine, accepted = apply([event], states)

    assert accepted == 1
    assert quarantine == []
    assert 1 not in states["customers"]


def test_events_processed_in_cdc_order(states, event_factory, isolated_validation):
    insert_record = {
        "customer_id": 2,
        "first_name": "New",
        "city_id": 10,
    }

    updated_record = {
        "customer_id": 2,
        "first_name": "Updated",
        "city_id": 10,
    }

    insert = event_factory(
        cdc_id=101,
        record_id=2,
        new_data=json.dumps(insert_record),
    )

    update = event_factory(
        cdc_id=102,
        operation="UPDATE",
        record_id=2,
        old_data=json.dumps(insert_record),
        new_data=json.dumps(updated_record),
    )

    delete = event_factory(
        cdc_id=103,
        operation="DELETE",
        record_id=2,
        old_data=json.dumps(updated_record),
    )

    quarantine, accepted = apply([delete, update, insert], states)

    assert accepted == 3
    assert quarantine == []
    assert 2 not in states["customers"]
    assert 1 in states["customers"]


def test_unsupported_table_quarantined(states, event_factory):
    event = event_factory(
        table_name="unknown_table",
        new_data=json.dumps({"id": 1}),
    )

    quarantine, accepted = apply([event], states)

    assert accepted == 0
    assert len(quarantine) == 1
    assert json.loads(quarantine[0]["rejection_reasons"]) == ["unsupported_table"]


def test_unsupported_operation_quarantined(states, event_factory):
    event = event_factory(operation="INVALID")

    quarantine, accepted = apply([event], states)

    assert accepted == 0
    assert json.loads(quarantine[0]["rejection_reasons"]) == ["unsupported_operation"]


def test_missing_new_data_quarantined(states, event_factory):
    event = event_factory(new_data=None)

    quarantine, accepted = apply([event], states)

    assert accepted == 0
    assert json.loads(quarantine[0]["rejection_reasons"]) == ["missing_new_data"]
    assert 2 not in states["customers"]


def test_invalid_json_quarantined(states, event_factory):
    event = event_factory(new_data="{invalid json")

    quarantine, accepted = apply([event], states)

    assert accepted == 0
    assert json.loads(quarantine[0]["rejection_reasons"]) == ["invalid_new_data_json"]


def test_non_object_payload_quarantined(states, event_factory):
    event = event_factory(new_data=json.dumps([1, 2, 3]))

    quarantine, accepted = apply([event], states)

    assert accepted == 0
    assert json.loads(quarantine[0]["rejection_reasons"]) == [
        "new_data_must_be_json_object"
    ]


def test_primary_key_mismatch_quarantined(states, event_factory):
    event = event_factory(
        record_id=2,
        new_data=json.dumps({"customer_id": 999}),
    )

    quarantine, accepted = apply([event], states)

    assert accepted == 0
    assert json.loads(quarantine[0]["rejection_reasons"]) == [
        "record_id_primary_key_mismatch"
    ]
    assert 2 not in states["customers"]


def test_delete_missing_target_quarantined(states, event_factory):
    event = event_factory(
        operation="DELETE",
        record_id=999,
    )

    quarantine, accepted = apply([event], states)

    assert accepted == 0
    assert json.loads(quarantine[0]["rejection_reasons"]) == ["delete_target_not_found"]


def test_delete_parent_with_children_quarantined(states, event_factory):
    states["rides"][10] = {
        "ride_id": 10,
        "customer_id": 1,
    }

    event = event_factory(
        operation="DELETE",
        record_id=1,
        old_data=json.dumps(states["customers"][1]),
    )

    quarantine, accepted = apply([event], states)

    assert accepted == 0
    assert 1 in states["customers"]
    assert 10 in states["rides"]

    reasons = json.loads(quarantine[0]["rejection_reasons"])

    assert reasons[0].startswith("delete_would_create_orphans:")


def test_validation_failure_preserves_existing_record(
    states, event_factory, monkeypatch
):
    monkeypatch.setattr(
        processor,
        "build_accepted_keys",
        lambda states: {},
    )
    monkeypatch.setattr(
        processor,
        "validate_event_record",
        lambda record, table_name, accepted_keys: (
            record,
            ["missing_required:first_name"],
        ),
    )

    event = event_factory(
        operation="UPDATE",
        record_id=1,
        old_data=json.dumps(states["customers"][1]),
        new_data=json.dumps({"customer_id": 1}),
    )

    quarantine, accepted = apply([event], states)

    assert accepted == 0
    assert states["customers"][1]["first_name"] == "Original"
    assert json.loads(quarantine[0]["rejection_reasons"]) == [
        "missing_required:first_name"
    ]


def test_empty_event_batch(states):
    quarantine, accepted = apply([], states)

    assert accepted == 0
    assert quarantine == []
    assert len(states["customers"]) == 1
