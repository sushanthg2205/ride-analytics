"""Build daily ride and payment analytics from Silver snapshots."""

from collections import defaultdict
from decimal import Decimal

import pyarrow as pa

RIDE_KPI_SCHEMA = pa.schema(
    [
        pa.field("booking_date", pa.date32()),
        pa.field("total_rides", pa.int64()),
        pa.field("completed_rides", pa.int64()),
        pa.field("cancelled_rides", pa.int64()),
        pa.field("other_rides", pa.int64()),
        pa.field("completion_rate_pct", pa.float64()),
        pa.field("cancellation_rate_pct", pa.float64()),
    ]
)

REVENUE_SCHEMA = pa.schema(
    [
        pa.field("payment_date", pa.date32()),
        pa.field("payment_method", pa.string()),
        pa.field("successful_payments", pa.int64()),
        pa.field("collected_revenue", pa.decimal128(20, 6)),
    ]
)


def percentage(numerator, denominator):
    """Calculate a percentage, handling zero denominators."""
    if denominator == 0:
        return 0.0

    return round(100 * numerator / denominator, 2)


def build_daily_ride_kpis(rides: pa.Table) -> pa.Table:
    """Aggregate ride activity by booking date."""

    groups = defaultdict(
        lambda: {
            "total_rides": 0,
            "completed_rides": 0,
            "cancelled_rides": 0,
            "other_rides": 0,
        }
    )

    columns = rides.select(["booking_time", "ride_status"])

    for batch in columns.to_batches(max_chunksize=10000):
        for row in batch.to_pylist():
            booking_time = row["booking_time"]

            if booking_time is None:
                raise ValueError("Ride has no booking_time.")

            day = booking_time.date()
            metrics = groups[day]
            metrics["total_rides"] += 1

            status = row["ride_status"]

            if status == "COMPLETED":
                metrics["completed_rides"] += 1
            elif status == "CANCELLED":
                metrics["cancelled_rides"] += 1
            else:
                metrics["other_rides"] += 1

    records = []

    for day, metrics in sorted(groups.items()):
        total = metrics["total_rides"]

        records.append(
            {
                "booking_date": day,
                **metrics,
                "completion_rate_pct": percentage(metrics["completed_rides"], total),
                "cancellation_rate_pct": percentage(metrics["cancelled_rides"], total),
            }
        )

    return pa.Table.from_pylist(records, schema=RIDE_KPI_SCHEMA)


def build_revenue_analytics(payments: pa.Table) -> pa.Table:
    """Aggregate successful payments by payment date and method."""

    groups = defaultdict(
        lambda: {
            "successful_payments": 0,
            "collected_revenue": Decimal("0"),
        }
    )

    columns = payments.select(
        [
            "payment_time",
            "payment_method",
            "payment_status",
            "amount",
        ]
    )

    for batch in columns.to_batches(max_chunksize=10000):
        for row in batch.to_pylist():
            if row["payment_status"] != "SUCCESS":
                continue

            payment_time = row["payment_time"]

            if payment_time is None:
                raise ValueError("Successful payment has no payment_time.")

            amount = row["amount"]

            if amount is None:
                raise ValueError("Successful payment has no amount.")

            key = (
                payment_time.date(),
                row["payment_method"],
            )

            groups[key]["successful_payments"] += 1
            groups[key]["collected_revenue"] += amount

    records = []

    for (day, method), metrics in sorted(groups.items()):
        records.append(
            {
                "payment_date": day,
                "payment_method": method,
                **metrics,
            }
        )

    return pa.Table.from_pylist(records, schema=REVENUE_SCHEMA)
