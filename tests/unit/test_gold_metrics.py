"""Unit tests for Gold transformations and reconciliation."""

from datetime import datetime
from decimal import Decimal

import pyarrow as pa
import pytest

from ride_analytics.gold.business_metrics import (
    aggregate_business_metrics,
)
from ride_analytics.gold.daily_metrics import (
    build_daily_ride_kpis,
    build_revenue_analytics,
    percentage,
)
from ride_analytics.gold.publisher import (
    build_gold_datasets,
    validate_gold_datasets,
)


@pytest.fixture
def sources():
    """Small deterministic Silver snapshots."""

    rides = pa.Table.from_pylist(
        [
            {
                "ride_id": 1,
                "customer_id": 101,
                "city_id": 1,
                "driver_id": 201,
                "vehicle_id": 301,
                "ride_status": "COMPLETED",
                "distance_km": Decimal("10.50"),
                "booking_time": datetime(2026, 1, 1, 9, 0),
            },
            {
                "ride_id": 2,
                "customer_id": 101,
                "city_id": 1,
                "driver_id": 201,
                "vehicle_id": 301,
                "ride_status": "CANCELLED",
                "distance_km": Decimal("5.00"),
                "booking_time": datetime(2026, 1, 1, 10, 0),
            },
            {
                "ride_id": 3,
                "customer_id": 102,
                "city_id": 2,
                "driver_id": 202,
                "vehicle_id": 302,
                "ride_status": "COMPLETED",
                "distance_km": Decimal("20.00"),
                "booking_time": datetime(2026, 1, 2, 11, 0),
            },
            {
                "ride_id": 4,
                "customer_id": 102,
                "city_id": 2,
                "driver_id": 202,
                "vehicle_id": 302,
                "ride_status": "PENDING",
                "distance_km": Decimal("3.00"),
                "booking_time": datetime(2026, 1, 2, 12, 0),
            },
        ]
    )

    payments = pa.Table.from_pylist(
        [
            {
                "ride_id": 1,
                "customer_id": 101,
                "payment_time": datetime(2026, 1, 1, 9, 30),
                "payment_method": "UPI",
                "payment_status": "SUCCESS",
                "amount": Decimal("250.50"),
            },
            {
                "ride_id": 2,
                "customer_id": 101,
                "payment_time": datetime(2026, 1, 1, 10, 30),
                "payment_method": "UPI",
                "payment_status": "FAILED",
                "amount": Decimal("100.00"),
            },
            {
                "ride_id": 3,
                "customer_id": 102,
                "payment_time": datetime(2026, 1, 2, 11, 30),
                "payment_method": "CARD",
                "payment_status": "SUCCESS",
                "amount": Decimal("400.25"),
            },
        ]
    )

    drivers = pa.Table.from_pylist(
        [
            {
                "driver_id": 201,
                "city_id": 1,
                "is_active": True,
                "rating": Decimal("4.80"),
            },
            {
                "driver_id": 202,
                "city_id": 2,
                "is_active": True,
                "rating": Decimal("4.50"),
            },
            {
                "driver_id": 203,
                "city_id": 2,
                "is_active": False,
                "rating": Decimal("4.00"),
            },
        ]
    )

    vehicles = pa.Table.from_pylist(
        [
            {
                "vehicle_id": 301,
                "driver_id": 201,
                "vehicle_type": "SEDAN",
            },
            {
                "vehicle_id": 302,
                "driver_id": 202,
                "vehicle_type": "SUV",
            },
            {
                "vehicle_id": 303,
                "driver_id": 203,
                "vehicle_type": "SEDAN",
            },
        ]
    )

    customers = pa.Table.from_pylist(
        [
            {"customer_id": 101, "city_id": 1, "is_active": True},
            {"customer_id": 102, "city_id": 2, "is_active": True},
            {"customer_id": 103, "city_id": 2, "is_active": False},
        ]
    )

    cities = pa.Table.from_pylist(
        [
            {
                "city_id": 1,
                "city_name": "Hyderabad",
                "state_name": "Telangana",
                "country": "India",
            },
            {
                "city_id": 2,
                "city_name": "Bengaluru",
                "state_name": "Karnataka",
                "country": "India",
            },
            {
                "city_id": 3,
                "city_name": "Chennai",
                "state_name": "Tamil Nadu",
                "country": "India",
            },
        ]
    )

    return {
        "rides": rides,
        "payments": payments,
        "drivers": drivers,
        "vehicles": vehicles,
        "customers": customers,
        "cities": cities,
    }


def test_percentage():
    assert percentage(1, 4) == 25.0
    assert percentage(2, 3) == 66.67
    assert percentage(0, 0) == 0.0


def test_daily_ride_kpis(sources):
    result = build_daily_ride_kpis(sources["rides"]).to_pylist()

    assert len(result) == 2

    first = result[0]
    assert first["total_rides"] == 2
    assert first["completed_rides"] == 1
    assert first["cancelled_rides"] == 1
    assert first["other_rides"] == 0
    assert first["completion_rate_pct"] == 50.0
    assert first["cancellation_rate_pct"] == 50.0

    second = result[1]
    assert second["total_rides"] == 2
    assert second["completed_rides"] == 1
    assert second["other_rides"] == 1


def test_revenue_analytics(sources):
    result = build_revenue_analytics(sources["payments"]).to_pylist()

    assert len(result) == 2
    assert sum(row["successful_payments"] for row in result) == 2
    assert sum(
        (row["collected_revenue"] for row in result),
        Decimal("0"),
    ) == Decimal("650.75")


def test_driver_performance(sources):
    gold = build_gold_datasets(sources)
    drivers = {row["driver_id"]: row for row in gold["driver_performance"].to_pylist()}

    assert len(drivers) == 3
    assert drivers[201]["assigned_rides"] == 2
    assert drivers[201]["completed_rides"] == 1
    assert drivers[201]["cancelled_rides"] == 1
    assert drivers[201]["completion_rate_pct"] == 50.0
    assert drivers[201]["completed_distance_km"] == Decimal("10.50")

    assert drivers[202]["other_rides"] == 1
    assert drivers[202]["completed_distance_km"] == Decimal("20.00")

    assert drivers[203]["assigned_rides"] == 0
    assert drivers[203]["completion_rate_pct"] == 0.0


def test_vehicle_utilization(sources):
    gold = build_gold_datasets(sources)
    vehicles = {
        row["vehicle_id"]: row for row in gold["vehicle_utilization"].to_pylist()
    }

    assert len(vehicles) == 3
    assert vehicles[301]["assigned_rides"] == 2
    assert vehicles[301]["cancelled_rides"] == 1
    assert vehicles[301]["completed_distance_km"] == Decimal("10.50")
    assert vehicles[302]["other_rides"] == 1
    assert vehicles[303]["assigned_rides"] == 0


def test_customer_analytics(sources):
    gold = build_gold_datasets(sources)
    customers = {
        row["customer_id"]: row for row in gold["customer_analytics"].to_pylist()
    }

    assert len(customers) == 3
    assert customers[101]["total_rides"] == 2
    assert customers[101]["completed_rides"] == 1
    assert customers[101]["cancelled_rides"] == 1
    assert customers[101]["successful_payments"] == 1
    assert customers[101]["total_spending"] == Decimal("250.50")

    assert customers[102]["total_spending"] == Decimal("400.25")
    assert customers[103]["total_rides"] == 0
    assert customers[103]["total_spending"] == Decimal("0")


def test_city_performance(sources):
    gold = build_gold_datasets(sources)
    cities = {row["city_id"]: row for row in gold["city_performance"].to_pylist()}

    assert len(cities) == 3
    assert cities[1]["total_rides"] == 2
    assert cities[1]["collected_revenue"] == Decimal("250.50")
    assert cities[2]["total_rides"] == 2
    assert cities[2]["other_rides"] == 1
    assert cities[2]["collected_revenue"] == Decimal("400.25")
    assert cities[3]["total_rides"] == 0
    assert cities[3]["collected_revenue"] == Decimal("0")


def test_gold_reconciliation(sources):
    gold = build_gold_datasets(sources)
    summary = validate_gold_datasets(sources, gold)

    assert summary["total_rides"] == 4
    assert summary["successful_payments"] == 2
    assert Decimal(summary["collected_revenue"]) == Decimal("650.75")
    assert summary["gold_dataset_count"] == 6
    assert summary["total_gold_rows"] == 16


def test_reconciliation_rejects_missing_dimension_row(sources):
    gold = build_gold_datasets(sources)
    gold["driver_performance"] = gold["driver_performance"].slice(0, 2)

    with pytest.raises(ValueError, match="driver_performance: expected"):
        validate_gold_datasets(sources, gold)


def test_reconciliation_rejects_wrong_revenue(sources):
    gold = build_gold_datasets(sources)

    gold["revenue_analytics"] = gold["revenue_analytics"].slice(0, 1)

    with pytest.raises(ValueError, match="payment count mismatch"):
        validate_gold_datasets(sources, gold)


def test_missing_booking_time_rejected():
    rides = pa.table(
        {
            "booking_time": pa.array([None], type=pa.timestamp("us")),
            "ride_status": ["COMPLETED"],
        }
    )

    with pytest.raises(ValueError, match="Ride has no booking_time"):
        build_daily_ride_kpis(rides)


def test_missing_successful_payment_time_rejected():
    payments = pa.table(
        {
            "payment_time": pa.array([None], type=pa.timestamp("us")),
            "payment_method": ["UPI"],
            "payment_status": ["SUCCESS"],
            "amount": pa.array([Decimal("100")]),
        }
    )

    with pytest.raises(ValueError, match="Successful payment has no payment_time"):
        build_revenue_analytics(payments)


def test_missing_successful_payment_amount_rejected():
    payments = pa.table(
        {
            "payment_time": [datetime(2026, 1, 1)],
            "payment_method": ["UPI"],
            "payment_status": ["SUCCESS"],
            "amount": pa.array([None], type=pa.decimal128(20, 6)),
        }
    )

    with pytest.raises(ValueError, match="Successful payment has no amount"):
        build_revenue_analytics(payments)


def test_unknown_ride_reference_rejected(sources):
    payments = pa.table(
        {
            "ride_id": [999],
            "customer_id": [101],
            "amount": [Decimal("100")],
            "payment_status": ["SUCCESS"],
        }
    )

    with pytest.raises(ValueError, match="Payment references unknown ride 999"):
        aggregate_business_metrics(sources["rides"], payments)
