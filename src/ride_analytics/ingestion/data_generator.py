import random
from datetime import datetime, timedelta
from decimal import Decimal

import numpy as np
from faker import Faker

from ride_analytics.database.connection import get_connection

SEED = 42
fake = Faker("en_IN")
Faker.seed(SEED)
random.seed(SEED)
rng = np.random.default_rng(SEED)

NOW = datetime.now()

CITY_DATA = [
    ("Hyderabad", "Telangana", 17.3850, 78.4867),
    ("Bengaluru", "Karnataka", 12.9716, 77.5946),
    ("Chennai", "Tamil Nadu", 13.0827, 80.2707),
    ("Mumbai", "Maharashtra", 19.0760, 72.8777),
    ("Pune", "Maharashtra", 18.5204, 73.8567),
    ("Delhi", "Delhi", 28.6139, 77.2090),
    ("Kolkata", "West Bengal", 22.5726, 88.3639),
    ("Ahmedabad", "Gujarat", 23.0225, 72.5714),
    ("Jaipur", "Rajasthan", 26.9124, 75.7873),
    ("Kochi", "Kerala", 9.9312, 76.2673),
    ("Visakhapatnam", "Andhra Pradesh", 17.6868, 83.2185),
    ("Coimbatore", "Tamil Nadu", 11.0168, 76.9558),
    ("Lucknow", "Uttar Pradesh", 26.8467, 80.9462),
    ("Indore", "Madhya Pradesh", 22.7196, 75.8577),
    ("Bhopal", "Madhya Pradesh", 23.2599, 77.4126),
]

VEHICLE_TYPES = ["SEDAN", "SUV", "HATCHBACK", "AUTO", "BIKE"]

VEHICLE_MODELS = [
    ("Maruti Suzuki", "Swift"),
    ("Hyundai", "i20"),
    ("Tata", "Nexon"),
    ("Honda", "City"),
    ("Toyota", "Innova"),
    ("Mahindra", "XUV300"),
    ("Kia", "Seltos"),
    ("TVS", "Jupiter"),
    ("Bajaj", "Pulsar"),
]

RIDE_STATUSES = [
    "COMPLETED",
    "BOOKED",
    "DRIVER_ASSIGNED",
    "IN_PROGRESS",
    "CANCELLED",
]

PAYMENT_METHODS = [
    "UPI",
    "CARD",
    "CASH",
    "WALLET",
    "NET_BANKING",
]

PAYMENT_STATUSES = [
    "SUCCESS",
    "SUCCESS",
    "SUCCESS",
    "PENDING",
    "FAILED",
    "REFUNDED",
]


def copy_rows(connection, table, columns, rows):
    """Bulk-load rows into PostgreSQL using COPY."""
    column_sql = ", ".join(columns)
    sql = f"COPY {table} ({column_sql}) FROM STDIN"

    count = 0

    with connection.cursor().copy(sql) as copy:
        for row in rows:
            copy.write_row(row)
            count += 1

    print(f"{table}: {count:,} records inserted")
    return count


def fetch_ids(connection, table, id_column):
    """Fetch generated primary keys."""
    with connection.cursor() as cursor:
        cursor.execute(f"SELECT {id_column} FROM {table} ORDER BY {id_column}")
        return [row[0] for row in cursor.fetchall()]


def verify_empty_tables(connection):
    """Prevent accidental duplicate generation."""
    tables = [
        "cities",
        "customers",
        "drivers",
        "vehicles",
        "rides",
        "payments",
        "ride_events",
    ]

    with connection.cursor() as cursor:
        for table in tables:
            cursor.execute(f"SELECT COUNT(*) FROM {table}")
            count = cursor.fetchone()[0]

            if count:
                raise RuntimeError(
                    f"{table} already contains {count:,} records. "
                    "This generator requires empty operational tables."
                )


def generate_cities():
    for city_name, state_name, _, _ in CITY_DATA:
        yield city_name, state_name, "India", NOW


def generate_customers(city_ids, count):
    for index in range(count):
        yield (
            fake.first_name(),
            fake.last_name(),
            f"customer{index + 1:05d}@rideanalytics.in",
            f"9{index + 1:09d}",
            NOW - timedelta(days=random.randint(1, 1095)),
            random.choice(city_ids),
            random.random() > 0.03,
            NOW,
        )


def generate_drivers(city_ids, count):
    for index in range(count):
        yield (
            fake.first_name(),
            fake.last_name(),
            f"driver{index + 1:05d}@rideanalytics.in",
            f"8{index + 1:09d}",
            f"TS{index + 1:07d}",
            random.choice(city_ids),
            Decimal(str(round(random.uniform(3.5, 5.0), 2))),
            random.random() > 0.04,
            NOW - timedelta(days=random.randint(1, 1500)),
        )


def generate_vehicles(driver_ids):
    for index, driver_id in enumerate(driver_ids):
        manufacturer, model = random.choice(VEHICLE_MODELS)

        yield (
            driver_id,
            f"TS{index + 1:02d}AB{index + 1:04d}",
            random.choice(VEHICLE_TYPES),
            manufacturer,
            model,
            random.randint(2018, 2026),
            NOW,
        )


def generate_rides(
    customer_ids,
    driver_ids,
    vehicle_ids,
    city_ids,
    count,
):
    statuses = rng.choice(
        RIDE_STATUSES,
        size=count,
        p=[0.74, 0.08, 0.08, 0.05, 0.05],
    )

    for index in range(count):
        city_index = random.randrange(len(city_ids))
        city_id = city_ids[city_index]

        city_name, _, center_lat, center_lon = CITY_DATA[city_index]

        status = str(statuses[index])

        driver_index = random.randrange(len(driver_ids))
        driver_id = driver_ids[driver_index]
        vehicle_id = vehicle_ids[driver_index]

        if status == "BOOKED":
            driver_id = None
            vehicle_id = None

        booking_time = NOW - timedelta(seconds=random.randint(7200, 365 * 24 * 60 * 60))

        distance = Decimal(str(round(random.uniform(1.0, 40.0), 2)))
        surge = Decimal(str(random.choice([1.0, 1.0, 1.0, 1.2, 1.5, 2.0])))

        fare = ((Decimal("40.00") + distance * Decimal("14.00")) * surge).quantize(
            Decimal("0.01")
        )

        pickup_time = None
        dropoff_time = None

        if status in ("IN_PROGRESS", "COMPLETED"):
            pickup_time = booking_time + timedelta(minutes=random.randint(2, 20))

        if status == "COMPLETED":
            dropoff_time = pickup_time + timedelta(minutes=random.randint(10, 90))

        cancellation_reason = (
            random.choice(
                [
                    "Customer changed plans",
                    "Driver unavailable",
                    "Long waiting time",
                    "Incorrect pickup location",
                ]
            )
            if status == "CANCELLED"
            else None
        )

        yield (
            random.choice(customer_ids),
            driver_id,
            vehicle_id,
            city_id,
            f"{city_name} - {fake.street_name()}",
            f"{city_name} - {fake.street_name()}",
            Decimal(str(round(center_lat + random.uniform(-0.08, 0.08), 6))),
            Decimal(str(round(center_lon + random.uniform(-0.08, 0.08), 6))),
            Decimal(str(round(center_lat + random.uniform(-0.08, 0.08), 6))),
            Decimal(str(round(center_lon + random.uniform(-0.08, 0.08), 6))),
            booking_time,
            pickup_time,
            dropoff_time,
            distance,
            fare,
            surge,
            status,
            cancellation_reason,
            NOW,
        )


def generate_payments(ride_records):
    """Generate payments using the actual ride fare and customer."""
    for ride_id, customer_id, fare_amount, booking_time in ride_records:
        yield (
            ride_id,
            customer_id,
            fare_amount,
            random.choice(PAYMENT_METHODS),
            random.choice(PAYMENT_STATUSES),
            f"RIDE-TXN-{ride_id:010d}",
            booking_time + timedelta(minutes=1),
            NOW,
        )


def generate_ride_events(ride_records):
    """Generate lifecycle events consistent with each ride status."""
    for (
        ride_id,
        status,
        booking_time,
        pickup_time,
        dropoff_time,
    ) in ride_records:
        events = [("RIDE_BOOKED", booking_time)]

        if status in ("DRIVER_ASSIGNED", "IN_PROGRESS", "COMPLETED"):
            events.append(("DRIVER_ASSIGNED", booking_time + timedelta(minutes=1)))

        if status in ("IN_PROGRESS", "COMPLETED") and pickup_time:
            events.append(("RIDE_STARTED", pickup_time))

        if status == "COMPLETED" and dropoff_time:
            events.append(("RIDE_COMPLETED", dropoff_time))

        if status == "CANCELLED":
            events.append(("RIDE_CANCELLED", booking_time + timedelta(minutes=2)))

        for event_type, event_time in events:
            yield (
                ride_id,
                event_type,
                event_time,
                f"{event_type.replace('_', ' ').title()} for ride {ride_id}",
                NOW,
            )


def run_data_generation(
    customer_count=10_000,
    driver_count=2_000,
    ride_count=100_000,
):
    print("=" * 65)
    print("RIDE ANALYTICS - SYNTHETIC DATA GENERATION")
    print("=" * 65)

    with get_connection() as connection:
        verify_empty_tables(connection)

        copy_rows(
            connection,
            "cities",
            ["city_name", "state_name", "country", "created_at"],
            generate_cities(),
        )

        city_ids = fetch_ids(connection, "cities", "city_id")

        copy_rows(
            connection,
            "customers",
            [
                "first_name",
                "last_name",
                "email",
                "phone",
                "registration_date",
                "city_id",
                "is_active",
                "created_at",
            ],
            generate_customers(city_ids, customer_count),
        )

        customer_ids = fetch_ids(connection, "customers", "customer_id")

        copy_rows(
            connection,
            "drivers",
            [
                "first_name",
                "last_name",
                "email",
                "phone",
                "license_number",
                "city_id",
                "rating",
                "is_active",
                "joined_at",
            ],
            generate_drivers(city_ids, driver_count),
        )

        driver_ids = fetch_ids(connection, "drivers", "driver_id")

        copy_rows(
            connection,
            "vehicles",
            [
                "driver_id",
                "registration_number",
                "vehicle_type",
                "manufacturer",
                "model",
                "manufacture_year",
                "created_at",
            ],
            generate_vehicles(driver_ids),
        )

        with connection.cursor() as cursor:
            cursor.execute("SELECT vehicle_id FROM vehicles ORDER BY driver_id")
            vehicle_ids = [row[0] for row in cursor.fetchall()]

        copy_rows(
            connection,
            "rides",
            [
                "customer_id",
                "driver_id",
                "vehicle_id",
                "city_id",
                "pickup_location",
                "dropoff_location",
                "pickup_latitude",
                "pickup_longitude",
                "dropoff_latitude",
                "dropoff_longitude",
                "booking_time",
                "pickup_time",
                "dropoff_time",
                "distance_km",
                "fare_amount",
                "surge_multiplier",
                "ride_status",
                "cancellation_reason",
                "updated_at",
            ],
            generate_rides(
                customer_ids,
                driver_ids,
                vehicle_ids,
                city_ids,
                ride_count,
            ),
        )

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT ride_id, customer_id, fare_amount, booking_time
                FROM rides
                ORDER BY ride_id
                """
            )
            payment_records = cursor.fetchall()

        copy_rows(
            connection,
            "payments",
            [
                "ride_id",
                "customer_id",
                "amount",
                "payment_method",
                "payment_status",
                "transaction_reference",
                "payment_time",
                "created_at",
            ],
            generate_payments(payment_records),
        )

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT ride_id, ride_status, booking_time,
                       pickup_time, dropoff_time
                FROM rides
                ORDER BY ride_id
                """
            )
            event_records = cursor.fetchall()

        copy_rows(
            connection,
            "ride_events",
            [
                "ride_id",
                "event_type",
                "event_timestamp",
                "event_description",
                "created_at",
            ],
            generate_ride_events(event_records),
        )

    print("\nDATA GENERATION COMPLETED SUCCESSFULLY.")
    print("=" * 65)


if __name__ == "__main__":
    run_data_generation()
