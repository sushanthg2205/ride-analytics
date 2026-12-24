"""Build customer and city Gold analytics."""

from collections import defaultdict
from decimal import Decimal

import pyarrow as pa

from ride_analytics.gold.daily_metrics import percentage
from ride_analytics.gold.operational_metrics import (
    empty_metrics,
    update_metrics,
)

MONEY = pa.decimal128(24, 6)

CUSTOMER_SCHEMA = pa.schema(
    [
        pa.field("customer_id", pa.int64()),
        pa.field("city_id", pa.int64()),
        pa.field("is_active", pa.bool_()),
        pa.field("total_rides", pa.int64()),
        pa.field("completed_rides", pa.int64()),
        pa.field("cancelled_rides", pa.int64()),
        pa.field("other_rides", pa.int64()),
        pa.field("completion_rate_pct", pa.float64()),
        pa.field("successful_payments", pa.int64()),
        pa.field("total_spending", MONEY),
    ]
)

CITY_SCHEMA = pa.schema(
    [
        pa.field("city_id", pa.int64()),
        pa.field("city_name", pa.string()),
        pa.field("state_name", pa.string()),
        pa.field("country", pa.string()),
        pa.field("total_rides", pa.int64()),
        pa.field("completed_rides", pa.int64()),
        pa.field("cancelled_rides", pa.int64()),
        pa.field("other_rides", pa.int64()),
        pa.field("completion_rate_pct", pa.float64()),
        pa.field("successful_payments", pa.int64()),
        pa.field("collected_revenue", MONEY),
    ]
)


def empty_payment_metrics():
    return {
        "successful_payments": 0,
        "amount": Decimal("0"),
    }


def aggregate_business_metrics(rides, payments):
    """Aggregate rides and payments independently."""

    customer_rides = defaultdict(empty_metrics)
    city_rides = defaultdict(empty_metrics)
    customer_payments = defaultdict(empty_payment_metrics)
    city_payments = defaultdict(empty_payment_metrics)

    ride_cities = {}

    ride_columns = rides.select(["ride_id", "customer_id", "city_id", "ride_status"])

    for batch in ride_columns.to_batches(max_chunksize=10000):
        for row in batch.to_pylist():
            ride_id = row["ride_id"]
            customer_id = row["customer_id"]
            city_id = row["city_id"]
            status = row["ride_status"]

            ride_cities[ride_id] = city_id

            update_metrics(customer_rides[customer_id], status, None)
            update_metrics(city_rides[city_id], status, None)

    payment_columns = payments.select(
        ["ride_id", "customer_id", "amount", "payment_status"]
    )

    for batch in payment_columns.to_batches(max_chunksize=10000):
        for row in batch.to_pylist():
            if row["payment_status"] != "SUCCESS":
                continue

            amount = row["amount"]

            if amount is None:
                raise ValueError("Successful payment has no amount.")

            ride_id = row["ride_id"]

            if ride_id not in ride_cities:
                raise ValueError(f"Payment references unknown ride {ride_id}.")

            city_id = ride_cities[ride_id]
            customer_id = row["customer_id"]

            for metrics in (
                customer_payments[customer_id],
                city_payments[city_id],
            ):
                metrics["successful_payments"] += 1
                metrics["amount"] += amount

    return (
        customer_rides,
        city_rides,
        customer_payments,
        city_payments,
    )


def build_customer_analytics(customers, ride_metrics, payment_metrics):
    records = []

    columns = customers.select(["customer_id", "city_id", "is_active"])

    for customer in columns.to_pylist():
        customer_id = customer["customer_id"]

        rides = ride_metrics.get(customer_id, empty_metrics())
        payments = payment_metrics.get(customer_id, empty_payment_metrics())

        records.append(
            {
                **customer,
                "total_rides": rides["assigned_rides"],
                "completed_rides": rides["completed_rides"],
                "cancelled_rides": rides["cancelled_rides"],
                "other_rides": rides["other_rides"],
                "completion_rate_pct": percentage(
                    rides["completed_rides"],
                    rides["assigned_rides"],
                ),
                "successful_payments": payments["successful_payments"],
                "total_spending": payments["amount"],
            }
        )

    return pa.Table.from_pylist(records, schema=CUSTOMER_SCHEMA)


def build_city_performance(cities, ride_metrics, payment_metrics):
    records = []

    columns = cities.select(["city_id", "city_name", "state_name", "country"])

    for city in columns.to_pylist():
        city_id = city["city_id"]

        rides = ride_metrics.get(city_id, empty_metrics())
        payments = payment_metrics.get(city_id, empty_payment_metrics())

        records.append(
            {
                **city,
                "total_rides": rides["assigned_rides"],
                "completed_rides": rides["completed_rides"],
                "cancelled_rides": rides["cancelled_rides"],
                "other_rides": rides["other_rides"],
                "completion_rate_pct": percentage(
                    rides["completed_rides"],
                    rides["assigned_rides"],
                ),
                "successful_payments": payments["successful_payments"],
                "collected_revenue": payments["amount"],
            }
        )

    return pa.Table.from_pylist(records, schema=CITY_SCHEMA)
