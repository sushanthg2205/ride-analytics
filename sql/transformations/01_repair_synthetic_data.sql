BEGIN;

-- =====================================================
-- 1. Reconcile payment amounts with actual ride fares
-- =====================================================

UPDATE payments AS p
SET amount = r.fare_amount
FROM rides AS r
WHERE p.ride_id = r.ride_id
  AND p.amount IS DISTINCT FROM r.fare_amount;


-- =====================================================
-- 2. Rebuild synthetic ride lifecycle events
-- =====================================================

-- Only the synthetic ride_events table is cleared.
-- Operational rides and CDC history are preserved.

DELETE FROM ride_events;


-- Every ride has a booking event.

INSERT INTO ride_events (
    ride_id,
    event_type,
    event_timestamp,
    event_description,
    created_at
)
SELECT
    ride_id,
    'RIDE_BOOKED',
    booking_time,
    'Ride booked for ride ' || ride_id,
    CURRENT_TIMESTAMP
FROM rides;


-- Driver assignment for assigned, active and completed rides.

INSERT INTO ride_events (
    ride_id,
    event_type,
    event_timestamp,
    event_description,
    created_at
)
SELECT
    ride_id,
    'DRIVER_ASSIGNED',
    booking_time + INTERVAL '1 minute',
    'Driver assigned for ride ' || ride_id,
    CURRENT_TIMESTAMP
FROM rides
WHERE ride_status IN (
    'DRIVER_ASSIGNED',
    'IN_PROGRESS',
    'COMPLETED'
);


-- Ride started for active and completed rides.

INSERT INTO ride_events (
    ride_id,
    event_type,
    event_timestamp,
    event_description,
    created_at
)
SELECT
    ride_id,
    'RIDE_STARTED',
    pickup_time,
    'Ride started for ride ' || ride_id,
    CURRENT_TIMESTAMP
FROM rides
WHERE ride_status IN ('IN_PROGRESS', 'COMPLETED')
  AND pickup_time IS NOT NULL;


-- Completion events only for completed rides.

INSERT INTO ride_events (
    ride_id,
    event_type,
    event_timestamp,
    event_description,
    created_at
)
SELECT
    ride_id,
    'RIDE_COMPLETED',
    dropoff_time,
    'Ride completed for ride ' || ride_id,
    CURRENT_TIMESTAMP
FROM rides
WHERE ride_status = 'COMPLETED'
  AND dropoff_time IS NOT NULL;


-- Cancellation events only for cancelled rides.

INSERT INTO ride_events (
    ride_id,
    event_type,
    event_timestamp,
    event_description,
    created_at
)
SELECT
    ride_id,
    'RIDE_CANCELLED',
    booking_time + INTERVAL '2 minutes',
    'Ride cancelled for ride ' || ride_id,
    CURRENT_TIMESTAMP
FROM rides
WHERE ride_status = 'CANCELLED';


COMMIT;