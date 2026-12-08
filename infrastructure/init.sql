
BEGIN;

-- ==========================================
-- VTC DATA PLATFORM
-- Transactional Database - PostgreSQL
-- ==========================================


-- 1. TABLE DES CLIENTS

CREATE TABLE IF NOT EXISTS customers (
    customer_id VARCHAR(30) PRIMARY KEY,
    first_name VARCHAR(100) NOT NULL,
    last_name VARCHAR(100) NOT NULL,
    email VARCHAR(150) UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- 2. TABLE DES CHAUFFEURS

CREATE TABLE IF NOT EXISTS drivers (
    driver_id VARCHAR(30) PRIMARY KEY,
    first_name VARCHAR(100) NOT NULL,
    last_name VARCHAR(100) NOT NULL,
    rating NUMERIC(3,2) CHECK (rating BETWEEN 0 AND 5),
    status VARCHAR(20) NOT NULL DEFAULT 'OFFLINE'
        CHECK (status IN (
            'AVAILABLE',
            'BUSY',
            'OFFLINE'
        )),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- 3. TABLE DES VEHICULES

CREATE TABLE IF NOT EXISTS vehicles (
    vehicle_id VARCHAR(30) PRIMARY KEY,
    driver_id VARCHAR(30) NOT NULL
        REFERENCES drivers(driver_id),
    brand VARCHAR(50),
    model VARCHAR(50),
    production_year INTEGER,
    license_plate VARCHAR(20) UNIQUE NOT NULL,
    category VARCHAR(20)
        CHECK (category IN (
            'STANDARD',
            'COMFORT',
            'PREMIUM'
        ))
);


-- 4. TABLE DES ZONES GEOGRAPHIQUES

CREATE TABLE IF NOT EXISTS zones (
    zone_id VARCHAR(30) PRIMARY KEY,
    zone_name VARCHAR(100) NOT NULL,
    city VARCHAR(100) NOT NULL,
    latitude DOUBLE PRECISION
        CHECK (latitude BETWEEN -90 AND 90),
    longitude DOUBLE PRECISION
        CHECK (longitude BETWEEN -180 AND 180),
    radius_m INTEGER NOT NULL DEFAULT 1000
        CHECK (radius_m > 0)
);


-- 5. TABLE DES COURSES

CREATE TABLE IF NOT EXISTS rides (
    ride_id VARCHAR(30) PRIMARY KEY,

    customer_id VARCHAR(30) NOT NULL
        REFERENCES customers(customer_id),

    driver_id VARCHAR(30)
        REFERENCES drivers(driver_id),

    vehicle_id VARCHAR(30)
        REFERENCES vehicles(vehicle_id),

    pickup_zone_id VARCHAR(30)
        REFERENCES zones(zone_id),

    dropoff_zone_id VARCHAR(30)
        REFERENCES zones(zone_id),

    status VARCHAR(20) NOT NULL
        CHECK (status IN (
            'REQUESTED',
            'ACCEPTED',
            'IN_PROGRESS',
            'COMPLETED',
            'CANCELLED'
        )),

    requested_at TIMESTAMPTZ NOT NULL,
    accepted_at TIMESTAMPTZ,
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    cancelled_at TIMESTAMPTZ,

    distance_km NUMERIC(10,2)
        CHECK (distance_km >= 0),

    fare_amount NUMERIC(10,2)
        CHECK (fare_amount >= 0),

    driver_earnings NUMERIC(10,2)
        CHECK (driver_earnings >= 0),

    currency CHAR(3) NOT NULL DEFAULT 'CAD',

    cancellation_reason VARCHAR(200),

    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- 6. TABLE DES PAIEMENTS

CREATE TABLE IF NOT EXISTS payments (
    payment_id VARCHAR(30) PRIMARY KEY,

    ride_id VARCHAR(30) NOT NULL
        REFERENCES rides(ride_id),

    amount NUMERIC(10,2) NOT NULL
        CHECK (amount >= 0),

    currency CHAR(3) NOT NULL DEFAULT 'CAD',

    payment_method VARCHAR(20) NOT NULL
        CHECK (payment_method IN (
            'CARD',
            'CASH',
            'WALLET'
        )),

    status VARCHAR(20) NOT NULL
        CHECK (status IN (
            'PENDING',
            'CAPTURED',
            'FAILED',
            'REFUNDED'
        )),

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    paid_at TIMESTAMPTZ,
    refunded_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- 7. INDEX POUR OPTIMISER LES REQUETES

CREATE INDEX IF NOT EXISTS idx_rides_customer
    ON rides(customer_id);

CREATE INDEX IF NOT EXISTS idx_rides_driver
    ON rides(driver_id);

CREATE INDEX IF NOT EXISTS idx_rides_status
    ON rides(status);

CREATE INDEX IF NOT EXISTS idx_rides_requested_at
    ON rides(requested_at);

CREATE INDEX IF NOT EXISTS idx_rides_pickup_zone
    ON rides(pickup_zone_id);

CREATE INDEX IF NOT EXISTS idx_payments_ride
    ON payments(ride_id);

CREATE INDEX IF NOT EXISTS idx_rides_updated_at
    ON rides(updated_at);

CREATE INDEX IF NOT EXISTS idx_payments_updated_at
    ON payments(updated_at);

CREATE INDEX IF NOT EXISTS idx_drivers_updated_at
    ON drivers(updated_at);

COMMIT;
