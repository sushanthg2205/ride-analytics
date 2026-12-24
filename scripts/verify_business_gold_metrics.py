"""Verify customer and city Gold analytics."""

import logging
from decimal import Decimal

from ride_analytics.gold.business_metrics import (
    aggregate_business_metrics,
    build_city_performance,
    build_customer_analytics,
)
from ride_analytics.gold.source_loader import load_gold_sources


def main():
    logging.basicConfig(level=logging.INFO)

    datasets, manifest, _ = load_gold_sources()

    (
        customer_rides,
        city_rides,
        customer_payments,
        city_payments,
    ) = aggregate_business_metrics(
        datasets["rides"],
        datasets["payments"],
    )

    customers = build_customer_analytics(
        datasets["customers"],
        customer_rides,
        customer_payments,
    )

    cities = build_city_performance(
        datasets["cities"],
        city_rides,
        city_payments,
    )

    customer_rows = customers.to_pylist()
    city_rows = cities.to_pylist()

    assert customers.num_rows == datasets["customers"].num_rows
    assert cities.num_rows == datasets["cities"].num_rows

    assert len({r["customer_id"] for r in customer_rows}) == customers.num_rows
    assert len({r["city_id"] for r in city_rows}) == cities.num_rows

    customer_total = sum(r["total_rides"] for r in customer_rows)
    city_total = sum(r["total_rides"] for r in city_rows)

    assert customer_total == datasets["rides"].num_rows
    assert city_total == datasets["rides"].num_rows

    successful = 0
    expected_revenue = Decimal("0")

    payment_columns = datasets["payments"].select(["payment_status", "amount"])

    for batch in payment_columns.to_batches(max_chunksize=10000):
        for row in batch.to_pylist():
            if row["payment_status"] == "SUCCESS":
                successful += 1
                expected_revenue += row["amount"]

    customer_spending = sum(
        (r["total_spending"] for r in customer_rows),
        Decimal("0"),
    )

    city_revenue = sum(
        (r["collected_revenue"] for r in city_rows),
        Decimal("0"),
    )

    assert customer_spending == expected_revenue
    assert city_revenue == expected_revenue

    assert sum(r["successful_payments"] for r in customer_rows) == successful

    assert sum(r["successful_payments"] for r in city_rows) == successful

    for row in customer_rows + city_rows:
        assert row["total_rides"] == (
            row["completed_rides"] + row["cancelled_rides"] + row["other_rides"]
        )

    print("\n========== BUSINESS GOLD METRICS ==========")
    print(f"Silver manifest: {manifest}")
    print(f"Customer Gold rows: {customers.num_rows}")
    print(f"City Gold rows: {cities.num_rows}")
    print(f"Customer ride total: {customer_total}")
    print(f"City ride total: {city_total}")
    print(f"Successful payments: {successful}")
    print(f"Customer spending: {customer_spending:,.2f}")
    print(f"City revenue: {city_revenue:,.2f}")

    print(
        "Customers with zero rides:",
        sum(r["total_rides"] == 0 for r in customer_rows),
    )

    print("\nTop 5 customers by spending:")

    for row in sorted(
        customer_rows,
        key=lambda r: r["total_spending"],
        reverse=True,
    )[:5]:
        print(row)

    print("\nTop 5 cities by collected revenue:")

    for row in sorted(
        city_rows,
        key=lambda r: r["collected_revenue"],
        reverse=True,
    )[:5]:
        print(row)

    print("\nBusiness Gold metrics verification PASSED.")


if __name__ == "__main__":
    main()
