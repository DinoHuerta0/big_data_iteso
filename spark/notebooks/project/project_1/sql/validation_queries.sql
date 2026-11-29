-- =====================================================================
-- Validation queries: run them while the producer and consumer are running
-- docker exec -it postgres-iteso psql -U postgres -d dbiteso
-- =====================================================================

-- 1. Trips by status (re-run it: the numbers keep growing)
SELECT status, COUNT(*) AS trips
FROM trips
GROUP BY status
ORDER BY trips DESC;

-- 2. Revenue and cancel rate per municipality (joins trips with zones)
SELECT z.municipality,
       COUNT(*)                                                    AS trips,
       SUM(CASE WHEN t.status = 'completed' THEN 1 ELSE 0 END)     AS completed,
       ROUND(AVG(CASE WHEN t.status = 'cancelled' THEN 1.0 ELSE 0 END), 3) AS cancel_rate,
       ROUND(SUM(COALESCE(t.fare_mxn, 0) + COALESCE(t.tip_mxn, 0)), 2)    AS revenue_mxn
FROM trips t
JOIN zones z ON z.zone_id = t.pickup_zone
GROUP BY z.municipality
ORDER BY revenue_mxn DESC;

-- 3. Latest 5-minute windows per zone and their demand level
SELECT window_start, zone_name, requests, completed, cancelled,
       avg_surge, demand_level, updated_at
FROM zone_demand_5min
ORDER BY window_start DESC, requests DESC
LIMIT 15;

-- 4. Top 10 drivers by their best 15-minute sliding window
--    (each trip belongs to 3 overlapping windows, so we use MAX, not SUM)
SELECT driver_id,
       MAX(trips_completed) AS best_window_trips,
       MAX(revenue_mxn)     AS best_window_revenue,
       ROUND(AVG(avg_passenger_rating), 2) AS avg_rating
FROM driver_earnings_15min
GROUP BY driver_id
ORDER BY best_window_revenue DESC
LIMIT 10;

-- 5. Most frequent routes (origin -> destination)
SELECT o.zone_name AS origin, d.zone_name AS destination,
       SUM(r.trips) AS trips, ROUND(AVG(r.avg_fare_mxn), 2) AS avg_fare_mxn
FROM route_flows_15min r
JOIN zones o ON o.zone_id = r.pickup_zone
JOIN zones d ON d.zone_id = r.dropoff_zone
GROUP BY o.zone_name, d.zone_name
ORDER BY trips DESC
LIMIT 10;

-- 6. Stream-stream join result: average waiting time per vehicle type
SELECT vehicle_type,
       COUNT(*)                        AS trips,
       ROUND(AVG(total_minutes), 2)    AS avg_total_min,
       ROUND(AVG(waiting_minutes), 2)  AS avg_waiting_min
FROM trip_cycle_times
GROUP BY vehicle_type
ORDER BY trips DESC;

-- 7. Upsert check: no duplicated trips even though the producer re-sends events
SELECT COUNT(*) AS rows, COUNT(DISTINCT trip_id) AS distinct_trips FROM trips;

