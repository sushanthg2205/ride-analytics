"""Verify daily Gold transformations against Silver data."""

import logging
from decimal import Decimal

from ride_analytics.gold.daily_metrics import (
    build_daily_ride_kpis,
    build_revenue_analytics,
)
from ride_analytics.gold.source_loader import load_gold_sources


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    datasets, silver_manifest, _ = load_gold_sources()

    rides = datasets["rides"]
    payments = datasets["payments"]

    daily_kpis = build_daily_ride_kpis(rides)
    revenue = build_revenue_analytics(payments)

    ride_rows = daily_kpis.to_pylist()
    revenue_rows = revenue.to_pylist()

    total_rides = sum(r["total_rides"] for r in ride_rows)
    completed = sum(r["completed_rides"] for r in ride_rows)
    cancelled = sum(r["cancelled_rides"] for r in ride_rows)
    other = sum(r["other_rides"] for r in ride_rows)

    successful_payments = sum(r["successful_payments"] for r in revenue_rows)

    collected_revenue = sum(
        (r["collected_revenue"] for r in revenue_rows),
        Decimal("0"),
    )

    assert total_rides == rides.num_rows
    assert completed + cancelled + other == total_rides

    print("\n========== DAILY GOLD METRICS ==========")
    print(f"Silver manifest: {silver_manifest}")
    print(f"Daily KPI rows: {daily_kpis.num_rows}")
    print(f"Revenue analytics rows: {revenue.num_rows}")
    print(f"Total rides: {total_rides}")
    print(f"Completed rides: {completed}")
    print(f"Cancelled rides: {cancelled}")
    print(f"Other rides: {other}")
    print(f"Successful payments: {successful_payments}")
    print(f"Collected revenue: {collected_revenue:,.2f}")

    print("\nSample daily KPIs:")
    for row in ride_rows[:5]:
        print(row)

    print("\nSample revenue analytics:")
    for row in revenue_rows[:5]:
        print(row)

    print("\nDaily Gold metrics verification PASSED.")


if __name__ == "__main__":
    main()
