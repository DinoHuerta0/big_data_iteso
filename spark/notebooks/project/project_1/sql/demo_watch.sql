-- =====================================================================
-- Live view of PostgreSQL for the demo (refreshes every 5 seconds)
--   docker cp demo_watch.sql postgres-iteso:/tmp/demo_watch.sql
--   docker exec -it postgres-iteso psql -U postgres -d dbiteso -f /tmp/demo_watch.sql
-- Ctrl+C to stop
-- =====================================================================
\pset footer off
SELECT COUNT(*)                                                    AS trips,
       COUNT(*) FILTER (WHERE status = 'requested')                AS requested,
       COUNT(*) FILTER (WHERE status = 'accepted')                 AS accepted,
       COUNT(*) FILTER (WHERE status = 'started')                  AS started,
       COUNT(*) FILTER (WHERE status = 'completed')                AS completed,
       COUNT(*) FILTER (WHERE status = 'cancelled')                AS cancelled,
       ROUND(SUM(COALESCE(fare_mxn, 0) + COALESCE(tip_mxn, 0)), 2) AS revenue_mxn,
       (SELECT COUNT(*) FROM zone_demand_5min)                     AS zone_windows,
       (SELECT COUNT(*) FROM driver_earnings_15min)                AS driver_windows,
       (SELECT COUNT(*) FROM route_flows_15min)                    AS route_windows,
       (SELECT COUNT(*) FROM trip_cycle_times)                     AS joined_trips
FROM trips
\watch 5
