
-- ============================================================
-- RIDE ANALYTICS
-- Operational PostgreSQL Database Schema
-- ============================================================

CREATE TABLE IF NOT EXISTS customers (
    customer_id BIGSERIAL PRIMARY KEY,
    first_name VARCHAR(100) NOT NULL,
    last_name VARCHAR(100) NOT NULL,
    email VARCHAR(255) NOT NULL UNIQUE,
    phone VARCHAR(20),
    registration_date TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    city_id BIGINT,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS cities (
    city_id BIGSERIAL PRIMARY KEY,
    city_name VARCHAR(100) NOT NULL UNIQUE,
    state_name VARCHAR(100) NOT NULL,
    country VARCHAR(100) NOT NULL DEFAULT 'India',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS drivers (
    driver_id BIGSERIAL PRIMARY KEY,
    first_name VARCHAR(100) NOT NULL,
    last_name VARCHAR(100) NOT NULL,
    email VARCHAR(255) NOT NULL UNIQUE,
    phone VARCHAR(20) NOT NULL UNIQUE,
    license_number VARCHAR(100) NOT NULL UNIQUE,
    city_id BIGINT REFERENCES cities(city_id),
    rating NUMERIC(3,2) DEFAULT 5.00,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    joined_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT valid_driver_rating CHECK (rating BETWEEN 0 AND 5)
);

CREATE TABLE IF NOT EXISTS vehicles (
    vehicle_id BIGSERIAL PRIMARY KEY,
    driver_id BIGINT NOT NULL REFERENCES drivers(driver_id),
    registration_number VARCHAR(30) NOT NULL UNIQUE,
    vehicle_type VARCHAR(50) NOT NULL,
    manufacturer VARCHAR(100),
    model VARCHAR(100),
    manufacture_year INTEGER,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

ALTER TABLE customers
ADD CONSTRAINT fk_customers_city
FOREIGN KEY (city_id) REFERENCES cities(city_id);

CREATE TABLE IF NOT EXISTS rides (
    ride_id BIGSERIAL PRIMARY KEY,
    customer_id BIGINT NOT NULL REFERENCES customers(customer_id),
    driver_id BIGINT REFERENCES drivers(driver_id),
    vehicle_id BIGINT REFERENCES vehicles(vehicle_id),
    city_id BIGINT NOT NULL REFERENCES cities(city_id),
    pickup_location VARCHAR(255) NOT NULL,
    dropoff_location VARCHAR(255) NOT NULL,
    pickup_latitude NUMERIC(10,7),
    pickup_longitude NUMERIC(10,7),
    dropoff_latitude NUMERIC(10,7),
    dropoff_longitude NUMERIC(10,7),
    booking_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    pickup_time TIMESTAMP,
    dropoff_time TIMESTAMP,
    distance_km NUMERIC(10,2),
    fare_amount NUMERIC(12,2) NOT NULL,
    surge_multiplier NUMERIC(5,2) DEFAULT 1.00,
    ride_status VARCHAR(30) NOT NULL DEFAULT 'BOOKED',
    cancellation_reason VARCHAR(255),
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT valid_ride_status CHECK (
        ride_status IN (
            'BOOKED', 'DRIVER_ASSIGNED', 'IN_PROGRESS',
            'COMPLETED', 'CANCELLED'
        )
    ),
    CONSTRAINT valid_fare CHECK (fare_amount >= 0),
    CONSTRAINT valid_distance CHECK (distance_km IS NULL OR distance_km >= 0)
);

CREATE TABLE IF NOT EXISTS payments (
    payment_id BIGSERIAL PRIMARY KEY,
    ride_id BIGINT NOT NULL REFERENCES rides(ride_id),
    customer_id BIGINT NOT NULL REFERENCES customers(customer_id),
    amount NUMERIC(12,2) NOT NULL,
    payment_method VARCHAR(30) NOT NULL,
    payment_status VARCHAR(30) NOT NULL DEFAULT 'PENDING',
    transaction_reference VARCHAR(100) UNIQUE,
    payment_time TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT valid_payment_amount CHECK (amount >= 0),
    CONSTRAINT valid_payment_method CHECK (
        payment_method IN ('UPI', 'CARD', 'CASH', 'WALLET', 'NET_BANKING')
    ),
    CONSTRAINT valid_payment_status CHECK (
        payment_status IN ('PENDING', 'SUCCESS', 'FAILED', 'REFUNDED')
    )
);

CREATE TABLE IF NOT EXISTS ride_events (
    event_id BIGSERIAL PRIMARY KEY,
    ride_id BIGINT NOT NULL REFERENCES rides(ride_id),
    event_type VARCHAR(50) NOT NULL,
    event_timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    event_description TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================
-- CDC EVENT STORE
-- ============================================================

CREATE TABLE IF NOT EXISTS cdc_events (
    cdc_id BIGSERIAL PRIMARY KEY,
    table_name VARCHAR(100) NOT NULL,
    operation VARCHAR(10) NOT NULL,
    record_id BIGINT,
    old_data JSONB,
    new_data JSONB,
    changed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================
-- INDEXES
-- ============================================================

CREATE INDEX IF NOT EXISTS idx_rides_customer
ON rides(customer_id);

CREATE INDEX IF NOT EXISTS idx_rides_driver
ON rides(driver_id);

CREATE INDEX IF NOT EXISTS idx_rides_booking_time
ON rides(booking_time);

CREATE INDEX IF NOT EXISTS idx_rides_status
ON rides(ride_status);

CREATE INDEX IF NOT EXISTS idx_rides_city
ON rides(city_id);

CREATE INDEX IF NOT EXISTS idx_payments_ride
ON payments(ride_id);

CREATE INDEX IF NOT EXISTS idx_payments_status
ON payments(payment_status);

CREATE INDEX IF NOT EXISTS idx_ride_events_ride
ON ride_events(ride_id);

CREATE INDEX IF NOT EXISTS idx_cdc_changed_at
ON cdc_events(changed_at);

CREATE INDEX IF NOT EXISTS idx_cdc_table_operation
ON cdc_events(table_name, operation);

-- ============================================================
-- GENERIC CDC TRIGGER FUNCTION
-- ============================================================

CREATE OR REPLACE FUNCTION capture_cdc_changes()
RETURNS TRIGGER AS $$
DECLARE
    old_record JSONB;
    new_record JSONB;
    primary_id BIGINT;
BEGIN
    IF TG_OP = 'INSERT' THEN
        new_record := to_jsonb(NEW);
        primary_id := (new_record ->> TG_ARGV[0])::BIGINT;

    ELSIF TG_OP = 'UPDATE' THEN
        old_record := to_jsonb(OLD);
        new_record := to_jsonb(NEW);
        primary_id := (new_record ->> TG_ARGV[0])::BIGINT;

    ELSIF TG_OP = 'DELETE' THEN
        old_record := to_jsonb(OLD);
        primary_id := (old_record ->> TG_ARGV[0])::BIGINT;
    END IF;

    INSERT INTO cdc_events (
        table_name,
        operation,
        record_id,
        old_data,
        new_data
    )
    VALUES (
        TG_TABLE_NAME,
        TG_OP,
        primary_id,
        old_record,
        new_record
    );

    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- ============================================================
-- CDC TRIGGERS
-- ============================================================

DROP TRIGGER IF EXISTS customers_cdc_trigger ON customers;
CREATE TRIGGER customers_cdc_trigger
AFTER INSERT OR UPDATE OR DELETE ON customers
FOR EACH ROW
EXECUTE FUNCTION capture_cdc_changes('customer_id');

DROP TRIGGER IF EXISTS drivers_cdc_trigger ON drivers;
CREATE TRIGGER drivers_cdc_trigger
AFTER INSERT OR UPDATE OR DELETE ON drivers
FOR EACH ROW
EXECUTE FUNCTION capture_cdc_changes('driver_id');

DROP TRIGGER IF EXISTS rides_cdc_trigger ON rides;
CREATE TRIGGER rides_cdc_trigger
AFTER INSERT OR UPDATE OR DELETE ON rides
FOR EACH ROW
EXECUTE FUNCTION capture_cdc_changes('ride_id');

DROP TRIGGER IF EXISTS payments_cdc_trigger ON payments;
CREATE TRIGGER payments_cdc_trigger
AFTER INSERT OR UPDATE OR DELETE ON payments
FOR EACH ROW
EXECUTE FUNCTION capture_cdc_changes('payment_id');

DROP TRIGGER IF EXISTS vehicles_cdc_trigger ON vehicles;
CREATE TRIGGER vehicles_cdc_trigger
AFTER INSERT OR UPDATE OR DELETE ON vehicles
FOR EACH ROW
EXECUTE FUNCTION capture_cdc_changes('vehicle_id');
