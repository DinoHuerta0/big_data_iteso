-- =====================================================================
-- Final Project Part II | Ride-sharing streaming sink (PostgreSQL)
-- Database: dbiteso
-- Timestamps are stored in UTC (spark.sql.session.timeZone = UTC)
-- =====================================================================

DROP TABLE IF EXISTS trip_cycle_times;
DROP TABLE IF EXISTS route_flows_15min;
DROP TABLE IF EXISTS driver_earnings_15min;
DROP TABLE IF EXISTS zone_demand_5min;
DROP TABLE IF EXISTS trips;
DROP TABLE IF EXISTS zones;

-- Staging tables are created by Spark on the first micro-batch
DROP TABLE IF EXISTS stg_trips;
DROP TABLE IF EXISTS stg_zone_demand;
DROP TABLE IF EXISTS stg_driver_earnings;
DROP TABLE IF EXISTS stg_route_flows;
DROP TABLE IF EXISTS stg_trip_cycle_times;

-- ---------------------------------------------------------------------
-- Dimension: zones of the Guadalajara Metropolitan Area
-- (read by Spark for the stream-static join)
-- ---------------------------------------------------------------------
CREATE TABLE zones (
    zone_id       VARCHAR(10)  PRIMARY KEY,
    zone_name     VARCHAR(60)  NOT NULL,
    municipality  VARCHAR(60)  NOT NULL,
    latitude      NUMERIC(9,6) NOT NULL,
    longitude     NUMERIC(9,6) NOT NULL
);

INSERT INTO zones (zone_id, zone_name, municipality, latitude, longitude) VALUES
    ('GDL-CEN', 'Centro Historico',   'Guadalajara',           20.676700, -103.347500),
    ('GDL-CHA', 'Chapultepec',        'Guadalajara',           20.673600, -103.370000),
    ('GDL-PRO', 'Providencia',        'Guadalajara',           20.695300, -103.388000),
    ('GDL-EXP', 'Expo / Minerva',     'Guadalajara',           20.653000, -103.392000),
    ('ZAP-AND', 'Andares',            'Zapopan',               20.710000, -103.412000),
    ('ZAP-CEN', 'Zapopan Centro',     'Zapopan',               20.721400, -103.391000),
    ('ZAP-PSO', 'Plaza del Sol',      'Zapopan',               20.649000, -103.402000),
    ('TLQ-CEN', 'Tlaquepaque Centro', 'San Pedro Tlaquepaque', 20.640000, -103.311000),
    ('TON-CEN', 'Tonala Centro',      'Tonala',                20.624000, -103.234000),
    ('TLJ-CEN', 'Tlajomulco',         'Tlajomulco de Zuniga',  20.473000, -103.444000),
    ('TLQ-ITE', 'ITESO',              'San Pedro Tlaquepaque', 20.608000, -103.415000),
    ('GDL-AIR', 'Aeropuerto GDL',     'Tlajomulco de Zuniga',  20.521800, -103.311200);

-- ---------------------------------------------------------------------
-- 1. trips: latest state of every trip (upsert by trip_id)
-- ---------------------------------------------------------------------
CREATE TABLE trips (
    trip_id              UUID          PRIMARY KEY,
    passenger_id         VARCHAR(10)   NOT NULL,
    driver_id            VARCHAR(10),
    vehicle_type         VARCHAR(10)   NOT NULL CHECK (vehicle_type IN ('economy', 'comfort', 'xl')),
    pickup_zone          VARCHAR(10)   NOT NULL REFERENCES zones (zone_id),
    dropoff_zone         VARCHAR(10)   NOT NULL REFERENCES zones (zone_id),
    distance_km          NUMERIC(6,2)  CHECK (distance_km >= 0),
    surge_multiplier     NUMERIC(3,1)  CHECK (surge_multiplier >= 1),
    payment_method       VARCHAR(10)   CHECK (payment_method IN ('card', 'cash', 'wallet')),
    status               VARCHAR(10)   NOT NULL
                         CHECK (status IN ('requested', 'accepted', 'started', 'completed', 'cancelled')),
    requested_at         TIMESTAMP,
    accepted_at          TIMESTAMP,
    started_at           TIMESTAMP,
    completed_at         TIMESTAMP,
    cancelled_at         TIMESTAMP,
    cancel_reason        VARCHAR(30),
    estimated_fare_mxn   NUMERIC(10,2) CHECK (estimated_fare_mxn >= 0),
    fare_mxn             NUMERIC(10,2) CHECK (fare_mxn >= 0),
    tip_mxn              NUMERIC(10,2) CHECK (tip_mxn >= 0),
    actual_duration_min  NUMERIC(6,1),
    passenger_rating     SMALLINT      CHECK (passenger_rating BETWEEN 1 AND 5),
    last_event_time      TIMESTAMP     NOT NULL,
    updated_at           TIMESTAMP     NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_trips_status      ON trips (status);
CREATE INDEX idx_trips_pickup_zone ON trips (pickup_zone);
CREATE INDEX idx_trips_driver      ON trips (driver_id);

-- ---------------------------------------------------------------------
-- 2. zone_demand_5min: tumbling window of 5 minutes per pickup zone
-- ---------------------------------------------------------------------
CREATE TABLE zone_demand_5min (
    window_start        TIMESTAMP     NOT NULL,
    window_end          TIMESTAMP     NOT NULL,
    zone_id             VARCHAR(10)   NOT NULL REFERENCES zones (zone_id),
    zone_name           VARCHAR(60),
    municipality        VARCHAR(60),
    requests            INTEGER       NOT NULL CHECK (requests >= 0),
    accepted            INTEGER       NOT NULL CHECK (accepted >= 0),
    completed           INTEGER       NOT NULL CHECK (completed >= 0),
    cancelled           INTEGER       NOT NULL CHECK (cancelled >= 0),
    cancel_rate         NUMERIC(6,4),
    revenue_mxn         NUMERIC(12,2),
    avg_fare_mxn        NUMERIC(10,2),
    avg_surge           NUMERIC(4,2),
    avg_pickup_eta_min  NUMERIC(6,2),
    demand_level        VARCHAR(6)    NOT NULL CHECK (demand_level IN ('LOW', 'NORMAL', 'HIGH')),
    updated_at          TIMESTAMP     NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, zone_id),
    CHECK (window_end > window_start)
);

-- ---------------------------------------------------------------------
-- 3. driver_earnings_15min: sliding window 15 min every 5 min
-- ---------------------------------------------------------------------
CREATE TABLE driver_earnings_15min (
    window_start          TIMESTAMP     NOT NULL,
    window_end            TIMESTAMP     NOT NULL,
    driver_id             VARCHAR(10)   NOT NULL,
    trips_completed       INTEGER       NOT NULL CHECK (trips_completed > 0),
    revenue_mxn           NUMERIC(12,2) NOT NULL CHECK (revenue_mxn >= 0),
    tips_mxn              NUMERIC(10,2),
    km_driven             NUMERIC(8,2),
    avg_passenger_rating  NUMERIC(3,2),
    updated_at            TIMESTAMP     NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, window_end, driver_id),
    CHECK (window_end > window_start)
);

-- ---------------------------------------------------------------------
-- 4. route_flows_15min: origin -> destination, tumbling window 15 min
-- ---------------------------------------------------------------------
CREATE TABLE route_flows_15min (
    window_start      TIMESTAMP     NOT NULL,
    window_end        TIMESTAMP     NOT NULL,
    pickup_zone       VARCHAR(10)   NOT NULL REFERENCES zones (zone_id),
    dropoff_zone      VARCHAR(10)   NOT NULL REFERENCES zones (zone_id),
    trips             INTEGER       NOT NULL CHECK (trips > 0),
    avg_distance_km   NUMERIC(6,2),
    avg_fare_mxn      NUMERIC(10,2),
    avg_duration_min  NUMERIC(6,2),
    updated_at        TIMESTAMP     NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start, pickup_zone, dropoff_zone)
);

-- ---------------------------------------------------------------------
-- 5. trip_cycle_times: result of the stream-stream join
-- ---------------------------------------------------------------------
CREATE TABLE trip_cycle_times (
    trip_id              UUID          PRIMARY KEY,
    pickup_zone          VARCHAR(10)   NOT NULL REFERENCES zones (zone_id),
    dropoff_zone         VARCHAR(10)   NOT NULL REFERENCES zones (zone_id),
    vehicle_type         VARCHAR(10),
    requested_at         TIMESTAMP     NOT NULL,
    completed_at         TIMESTAMP     NOT NULL,
    total_minutes        NUMERIC(7,2)  CHECK (total_minutes >= 0),
    actual_duration_min  NUMERIC(6,1),
    waiting_minutes      NUMERIC(7,2),
    fare_mxn             NUMERIC(10,2),
    CHECK (completed_at >= requested_at)
);
