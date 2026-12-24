"""Verify driver and vehicle Gold analytics."""

import logging

from ride_analytics.gold.operational_metrics import (
    aggregate_ride_usage,
    build_driver_performance,
    build_vehicle_utilization,
)
from ride_analytics.gold.source_loader import load_gold_sources


def main():
    logging.basicConfig(level=logging.INFO)

    datasets, manifest, _ = load_gold_sources()

    rides = datasets["rides"]

    driver_metrics, vehicle_metrics = aggregate_ride_usage(rides)

    drivers = build_driver_performance(datasets["drivers"], driver_metrics)

    vehicles = build_vehicle_utilization(datasets["vehicles"], vehicle_metrics)

    driver_rows = drivers.to_pylist()
    vehicle_rows = vehicles.to_pylist()

    driver_ids = {r["driver_id"] for r in driver_rows}
    vehicle_ids = {r["vehicle_id"] for r in vehicle_rows}

    assert len(driver_ids) == drivers.num_rows
    assert len(vehicle_ids) == vehicles.num_rows
    assert drivers.num_rows == datasets["drivers"].num_rows
    assert vehicles.num_rows == datasets["vehicles"].num_rows

    assigned_drivers = sum(r["assigned_rides"] for r in driver_rows)
    assigned_vehicles = sum(r["assigned_rides"] for r in vehicle_rows)

    assert assigned_drivers == sum(
        r["assigned_rides"] for key, r in driver_metrics.items() if key in driver_ids
    )

    assert assigned_vehicles == sum(
        r["assigned_rides"] for key, r in vehicle_metrics.items() if key in vehicle_ids
    )

    for row in driver_rows + vehicle_rows:
        assert row["assigned_rides"] == (
            row["completed_rides"] + row["cancelled_rides"] + row["other_rides"]
        )

    print("\n========== OPERATIONAL GOLD METRICS ==========")
    print(f"Silver manifest: {manifest}")
    print(f"Driver Gold rows: {drivers.num_rows}")
    print(f"Vehicle Gold rows: {vehicles.num_rows}")
    print(f"Driver assigned rides: {assigned_drivers}")
    print(f"Vehicle assigned rides: {assigned_vehicles}")

    print(
        "Drivers with zero rides:",
        sum(r["assigned_rides"] == 0 for r in driver_rows),
    )
    print(
        "Vehicles with zero rides:",
        sum(r["assigned_rides"] == 0 for r in vehicle_rows),
    )

    print("\nTop 5 drivers by completed rides:")
    for row in sorted(
        driver_rows,
        key=lambda r: r["completed_rides"],
        reverse=True,
    )[:5]:
        print(row)

    print("\nTop 5 vehicles by completed rides:")
    for row in sorted(
        vehicle_rows,
        key=lambda r: r["completed_rides"],
        reverse=True,
    )[:5]:
        print(row)

    print("\nOperational Gold metrics verification PASSED.")


if __name__ == "__main__":
    main()
