"""Validate CDC previous records against the current Silver state."""

import json

from ride_analytics.ingestion import silver_processing as validation


def validate_previous_record(event, current_record, table_name):
    """Check that CDC old_data matches the current business record."""
    raw_old_data = event.get("old_data")

    if not raw_old_data:
        return ["missing_old_data"]

    try:
        old_record = json.loads(raw_old_data)
    except (TypeError, json.JSONDecodeError):
        return ["invalid_old_data_json"]

    if not isinstance(old_record, dict):
        return ["old_data_must_be_json_object"]

    primary_key = validation.PRIMARY_KEYS[table_name]

    if old_record.get(primary_key) != event["record_id"]:
        return ["old_data_primary_key_mismatch"]

    converted, errors = validation.convert_record(
        old_record,
        table_name,
    )

    if errors:
        return [f"invalid_old_data:{error}" for error in errors]

    # Pipeline metadata is not part of the source business record.
    current_columns = {
        column for column in current_record if not column.startswith("_")
    }

    old_columns = {column for column in converted if not column.startswith("_")}

    if current_columns != old_columns:
        return ["old_data_columns_mismatch"]

    mismatched_columns = sorted(
        column
        for column in current_columns
        if current_record[column] != converted[column]
    )

    if mismatched_columns:
        return [f"old_data_mismatch:{column}" for column in mismatched_columns]

    return []
