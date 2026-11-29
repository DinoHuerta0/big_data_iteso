"""
RideSharingStream
=================
Final Project Part II | Big Data Engineering | ITESO

Every method used by consumer.ipynb lives here; the notebook only calls them.

Pipeline:
    Kafka (ride-events) -> parse JSON -> watermark + deduplication
        -> 5 streaming queries -> foreachBatch -> PostgreSQL upserts

Queries:
    1. trips                  latest state of every trip (upsert by trip_id)
    2. zone_demand_5min       tumbling window 5 min + stream-static join with zones
    3. driver_earnings_15min  sliding window 15 min every 5 min
    4. route_flows_15min      tumbling window 15 min, origin -> destination
    5. trip_cycle_times       stream-stream join trip_requested <-> trip_completed
"""

import os
import shutil
import time
from datetime import datetime
from pathlib import Path

import pyspark.sql.functions as F

from victorhuerta.spark_utils import SparkUtils


def load_env(path):
    """Reads KEY=VALUE lines from a .env file into os.environ (credentials
    stay out of the code and out of Git)."""
    env_path = Path(path)
    if not env_path.exists():
        raise FileNotFoundError(
            f".env not found at {env_path.resolve()} (current dir: {Path.cwd()})")
    # utf-8-sig removes the BOM that some Windows editors add
    for line in env_path.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            os.environ[key.strip()] = value.strip()


class RideSharingStream:

    def __init__(self, spark, kafka_bootstrap, topic, jdbc_url, db_properties,
                 checkpoint_dir, watermark="5 minutes", starting_offsets="latest",
                 trigger="10 seconds", high_demand=10, low_demand=2):
        self.spark = spark
        self.kafka_bootstrap = kafka_bootstrap
        self.topic = topic
        self.jdbc_url = jdbc_url
        self.db_properties = db_properties
        self.checkpoint_dir = checkpoint_dir.rstrip("/")
        self.watermark = watermark
        self.starting_offsets = starting_offsets
        self.trigger = trigger
        self.high_demand = high_demand
        self.low_demand = low_demand
        self.verbose = True        # print one line per micro-batch (notebook)
        self.upserted_rows = {}    # rows written to PostgreSQL per query

    # ------------------------------------------------------------------
    # Schema
    # ------------------------------------------------------------------
    @staticmethod
    def event_schema():
        return SparkUtils.generate_schema([
            ("event_id", "string"),
            ("event_type", "string"),
            ("event_time", "string"),
            ("trip_id", "string"),
            ("passenger_id", "string"),
            ("driver_id", "string"),
            ("vehicle_type", "string"),
            ("pickup_zone", "string"),
            ("dropoff_zone", "string"),
            ("pickup_lat", "double"),
            ("pickup_lon", "double"),
            ("dropoff_lat", "double"),
            ("dropoff_lon", "double"),
            ("distance_km", "double"),
            ("estimated_duration_min", "double"),
            ("surge_multiplier", "double"),
            ("payment_method", "string"),
            ("estimated_fare_mxn", "double"),
            ("fare_mxn", "double"),
            ("tip_mxn", "double"),
            ("actual_duration_min", "double"),
            ("pickup_eta_min", "double"),
            ("driver_rating", "double"),
            ("passenger_rating", "int"),
            ("cancel_reason", "string"),
            ("is_late", "boolean"),
        ])

    # ------------------------------------------------------------------
    # Source
    # ------------------------------------------------------------------
    def read_kafka(self):
        return (
            self.spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", self.kafka_bootstrap)
            .option("subscribe", self.topic)
            .option("startingOffsets", self.starting_offsets)
            .option("failOnDataLoss", "false")
            .load()
        )

    def parse_events(self, raw_df):
        """Kafka value (bytes) -> typed columns. event_time becomes a timestamp."""
        return (
            raw_df
            .select(
                F.col("key").cast("string").alias("kafka_key"),
                F.from_json(F.col("value").cast("string"), self.event_schema()).alias("data"),
                F.col("timestamp").alias("kafka_timestamp"),
            )
            .select("kafka_key", "data.*", "kafka_timestamp")
            .withColumn("event_time", F.to_timestamp(F.col("event_time")))
            .filter(F.col("event_id").isNotNull())
            .filter(F.col("event_time").isNotNull())
        )

    def clean_events(self, events_df):
        """Event-time watermark + deduplication of re-sent events."""
        return (
            events_df
            .withWatermark("event_time", self.watermark)
            .dropDuplicates(["event_id", "event_time"])
        )

    def read_zones(self):
        """Static dimension table read from PostgreSQL (stream-static join)."""
        return (
            self.spark.read
            .jdbc(url=self.jdbc_url, table="zones", properties=self.db_properties)
            .select(
                F.col("zone_id").alias("pickup_zone"),
                "zone_name",
                "municipality",
            )
        )

    # ------------------------------------------------------------------
    # Transformations
    # ------------------------------------------------------------------
    @staticmethod
    def build_trip_state(batch_df):
        """
        Runs inside foreachBatch (batch_df is a static DataFrame).
        Collapses every event of a trip in the micro-batch into one row,
        so the upsert never touches the same trip twice in one statement.
        """
        def time_of(event_type):
            return F.max(F.when(F.col("event_type") == event_type, F.col("event_time")))

        return (
            batch_df
            .groupBy("trip_id")
            .agg(
                F.max("passenger_id").alias("passenger_id"),
                F.max("driver_id").alias("driver_id"),
                F.max("vehicle_type").alias("vehicle_type"),
                F.max("pickup_zone").alias("pickup_zone"),
                F.max("dropoff_zone").alias("dropoff_zone"),
                F.max("distance_km").alias("distance_km"),
                F.max("surge_multiplier").alias("surge_multiplier"),
                F.max("payment_method").alias("payment_method"),
                F.regexp_replace(F.max_by("event_type", "event_time"), "trip_", "").alias("status"),
                time_of("trip_requested").alias("requested_at"),
                time_of("trip_accepted").alias("accepted_at"),
                time_of("trip_started").alias("started_at"),
                time_of("trip_completed").alias("completed_at"),
                time_of("trip_cancelled").alias("cancelled_at"),
                F.max("cancel_reason").alias("cancel_reason"),
                F.max("estimated_fare_mxn").alias("estimated_fare_mxn"),
                F.max("fare_mxn").alias("fare_mxn"),
                F.max("tip_mxn").alias("tip_mxn"),
                F.max("actual_duration_min").alias("actual_duration_min"),
                F.max("passenger_rating").alias("passenger_rating"),
                F.max("event_time").alias("last_event_time"),
            )
        )

    def build_zone_demand(self, events_df, zones_df):
        """Tumbling window of 5 minutes per pickup zone, enriched with zones."""
        def count_of(event_type):
            return F.sum(F.when(F.col("event_type") == event_type, 1).otherwise(0))

        return (
            events_df
            .join(zones_df, on="pickup_zone", how="left")
            .groupBy(F.window(F.col("event_time"), "5 minutes"),
                     "pickup_zone", "zone_name", "municipality")
            .agg(
                count_of("trip_requested").alias("requests"),
                count_of("trip_accepted").alias("accepted"),
                count_of("trip_completed").alias("completed"),
                count_of("trip_cancelled").alias("cancelled"),
                F.round(F.sum("fare_mxn"), 2).alias("revenue_mxn"),
                F.round(F.avg("fare_mxn"), 2).alias("avg_fare_mxn"),
                F.round(F.avg(F.when(F.col("event_type") == "trip_requested",
                                     F.col("surge_multiplier"))), 2).alias("avg_surge"),
                F.round(F.avg("pickup_eta_min"), 2).alias("avg_pickup_eta_min"),
            )
            .withColumn(
                "cancel_rate",
                F.when(F.col("requests") > 0,
                       F.round(F.col("cancelled") / F.col("requests"), 4))
                .otherwise(F.lit(0.0)),
            )
            .withColumn(
                "demand_level",
                F.when((F.col("requests") >= self.high_demand) | (F.col("avg_surge") >= 1.4), "HIGH")
                .when(F.col("requests") <= self.low_demand, "LOW")
                .otherwise("NORMAL"),
            )
            .select(
                F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                F.col("pickup_zone").alias("zone_id"),
                "zone_name", "municipality", "requests", "accepted", "completed",
                "cancelled", "cancel_rate", "revenue_mxn", "avg_fare_mxn",
                "avg_surge", "avg_pickup_eta_min", "demand_level",
            )
        )

    @staticmethod
    def build_driver_earnings(events_df):
        """Sliding window: 15 minutes, every 5 minutes, per driver."""
        return (
            events_df
            .filter(F.col("event_type") == "trip_completed")
            .groupBy(F.window(F.col("event_time"), "15 minutes", "5 minutes"), "driver_id")
            .agg(
                F.count("*").alias("trips_completed"),
                F.round(F.sum("fare_mxn"), 2).alias("revenue_mxn"),
                F.round(F.sum("tip_mxn"), 2).alias("tips_mxn"),
                F.round(F.sum("distance_km"), 2).alias("km_driven"),
                F.round(F.avg("passenger_rating"), 2).alias("avg_passenger_rating"),
            )
            .select(
                F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "driver_id", "trips_completed", "revenue_mxn", "tips_mxn",
                "km_driven", "avg_passenger_rating",
            )
        )

    @staticmethod
    def build_route_flows(events_df):
        """Tumbling window of 15 minutes: origin zone -> destination zone."""
        return (
            events_df
            .filter(F.col("event_type") == "trip_completed")
            .groupBy(F.window(F.col("event_time"), "15 minutes"), "pickup_zone", "dropoff_zone")
            .agg(
                F.count("*").alias("trips"),
                F.round(F.avg("distance_km"), 2).alias("avg_distance_km"),
                F.round(F.avg("fare_mxn"), 2).alias("avg_fare_mxn"),
                F.round(F.avg("actual_duration_min"), 2).alias("avg_duration_min"),
            )
            .select(
                F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "pickup_zone", "dropoff_zone", "trips",
                "avg_distance_km", "avg_fare_mxn", "avg_duration_min",
            )
        )

    def build_trip_cycle_times(self, events_df):
        """
        Stream-stream inner join: each trip_requested with its trip_completed.
        Both sides have their own watermark and the join has a time-range
        condition, so Spark knows when it can drop old state.
        It receives the parsed events (without the global watermark), because
        Spark does not allow redefining a watermark on the same stream.
        """
        requested = (
            events_df
            .filter(F.col("event_type") == "trip_requested")
            .select(
                F.col("trip_id").alias("req_trip_id"),
                F.col("event_time").alias("requested_at"),
                "pickup_zone", "dropoff_zone", "vehicle_type",
            )
            .withWatermark("requested_at", self.watermark)
        )
        completed = (
            events_df
            .filter(F.col("event_type") == "trip_completed")
            .select(
                F.col("trip_id").alias("comp_trip_id"),
                F.col("event_time").alias("completed_at"),
                "fare_mxn", "actual_duration_min",
            )
            .withWatermark("completed_at", self.watermark)
        )
        return (
            requested.join(
                completed,
                F.expr("""
                    req_trip_id = comp_trip_id AND
                    completed_at >= requested_at AND
                    completed_at <= requested_at + interval 2 hours
                """),
                "inner",
            )
            .withColumn(
                "total_minutes",
                F.round((F.unix_timestamp("completed_at") - F.unix_timestamp("requested_at")) / 60, 2),
            )
            .withColumn("waiting_minutes",
                        F.round(F.col("total_minutes") - F.col("actual_duration_min"), 2))
            .select(
                F.col("req_trip_id").alias("trip_id"),
                "pickup_zone", "dropoff_zone", "vehicle_type", "requested_at",
                "completed_at", "total_minutes", "actual_duration_min",
                "waiting_minutes", "fare_mxn",
            )
        )

    # ------------------------------------------------------------------
    # Sink: PostgreSQL upserts
    # ------------------------------------------------------------------
    def _jdbc_connection(self):
        """Opens a JDBC connection with the same PostgreSQL driver Spark uses
        (spark_jars), so no extra Python library is needed."""
        jvm = self.spark.sparkContext._jvm
        gateway = self.spark.sparkContext._gateway
        props = jvm.java.util.Properties()
        props.setProperty("user", self.db_properties["user"])
        props.setProperty("password", self.db_properties["password"])
        loader = jvm.org.apache.spark.util.Utils.getContextOrSparkClassLoader()
        driver_class = jvm.java.lang.Class.forName(self.db_properties["driver"], True, loader)
        driver = (driver_class
                  .getDeclaredConstructor(gateway.new_array(jvm.java.lang.Class, 0))
                  .newInstance(gateway.new_array(jvm.java.lang.Object, 0)))
        return driver.connect(self.jdbc_url, props)

    def execute_sql(self, sql):
        conn = self._jdbc_connection()
        try:
            stmt = conn.createStatement()
            stmt.executeUpdate(sql)
            stmt.close()
        finally:
            conn.close()

    def upsert(self, batch_df, staging_table, upsert_sql):
        """1) write the micro-batch to a staging table with JDBC
           2) INSERT ... SELECT ... ON CONFLICT ... DO UPDATE into the target table."""
        staging_properties = {**self.db_properties, "truncate": "true"}
        (batch_df.write
            .jdbc(url=self.jdbc_url, table=staging_table, mode="overwrite",
                  properties=staging_properties))
        self.execute_sql(upsert_sql.format(staging=staging_table))

    def make_batch_writer(self, name, staging_table, upsert_sql, transform=None):
        """Returns the function that foreachBatch calls for each micro-batch."""
        def write_batch(batch_df, batch_id):
            df = transform(batch_df) if transform else batch_df
            df = df.persist()
            rows = df.count()
            if rows > 0:
                self.upsert(df, staging_table, upsert_sql)
            df.unpersist()
            self.upserted_rows[name] = self.upserted_rows.get(name, 0) + rows
            if self.verbose:
                print(f"[{name}] batch {batch_id}: {rows} rows upserted")
        return write_batch

    def clean_checkpoints(self):
        dir_path = Path(self.checkpoint_dir)
        if dir_path.exists() and dir_path.is_dir():
            shutil.rmtree(dir_path)

    def start_query(self, df, name, output_mode, batch_writer):
        return (
            df.writeStream
            .queryName(name)
            .outputMode(output_mode)
            .foreachBatch(batch_writer)
            .option("checkpointLocation", f"{self.checkpoint_dir}/{name}")
            .trigger(processingTime=self.trigger)
            .start()
        )

    def start_all(self, parsed_df, zones_df):
        """Starts the 5 streaming queries and returns them in a dict."""
        events_df = self.clean_events(parsed_df)
        return {
            "trips": self.start_query(
                events_df, "trips", "append",
                self.make_batch_writer("trips", "stg_trips", UPSERT_TRIPS,
                                       transform=self.build_trip_state)),
            "zone_demand_5min": self.start_query(
                self.build_zone_demand(events_df, zones_df), "zone_demand_5min", "update",
                self.make_batch_writer("zone_demand_5min", "stg_zone_demand", UPSERT_ZONE_DEMAND)),
            "driver_earnings_15min": self.start_query(
                self.build_driver_earnings(events_df), "driver_earnings_15min", "update",
                self.make_batch_writer("driver_earnings_15min", "stg_driver_earnings",
                                       UPSERT_DRIVER_EARNINGS)),
            "route_flows_15min": self.start_query(
                self.build_route_flows(events_df), "route_flows_15min", "update",
                self.make_batch_writer("route_flows_15min", "stg_route_flows", UPSERT_ROUTE_FLOWS)),
            "trip_cycle_times": self.start_query(
                self.build_trip_cycle_times(parsed_df), "trip_cycle_times", "append",
                self.make_batch_writer("trip_cycle_times", "stg_trip_cycle_times",
                                       UPSERT_TRIP_CYCLE_TIMES,
                                       transform=lambda df: df.dropDuplicates(["trip_id"]))),
        }

    @staticmethod
    def show_progress(queries):
        for name, query in queries.items():
            progress = query.lastProgress or {}
            print(f"{name:<24} active={query.isActive} "
                  f"input_rows={progress.get('numInputRows', 0):<5} "
                  f"watermark={progress.get('eventTime', {}).get('watermark', '-')}")

    def print_dashboard(self, queries, started_at):
        """Terminal dashboard for the demo (no code on screen)."""
        uptime = int(time.time() - started_at)
        line = "=" * 112
        print("\033[2J\033[H", end="")  # clear the terminal
        print(line)
        print(f" RIDE-SHARING CONSUMER | Kafka topic: {self.topic} -> Spark Structured Streaming -> PostgreSQL")
        print(f" {datetime.now():%Y-%m-%d %H:%M:%S} | uptime {uptime // 60:02d}:{uptime % 60:02d} "
              f"| trigger {self.trigger} | watermark {self.watermark}")
        print(line)
        print(f" {'QUERY':<23}{'STATUS':<9}{'BATCH':>6}{'IN ROWS':>9}{'ROWS/S':>9}"
              f"{'STATE ROWS':>12}{'LATE DROPPED':>14}{'UPSERTED':>10}   WATERMARK (UTC)")
        print("-" * 112)
        for name, query in queries.items():
            progress = query.lastProgress or {}
            operators = progress.get("stateOperators", [])
            state_rows = sum(op.get("numRowsTotal", 0) for op in operators)
            dropped = sum(op.get("numRowsDroppedByWatermark", 0) for op in operators)
            watermark = progress.get("eventTime", {}).get("watermark", "-").replace("T", " ")[:19]
            status = "ACTIVE" if query.isActive else "STOPPED"
            print(f" {name:<23}{status:<9}{progress.get('batchId', '-'):>6}"
                  f"{progress.get('numInputRows', 0):>9}"
                  f"{progress.get('processedRowsPerSecond', 0.0):>9.1f}"
                  f"{state_rows:>12}{dropped:>14}{self.upserted_rows.get(name, 0):>10}   {watermark}")
        print("-" * 112)
        for name, query in queries.items():
            if query.exception():
                print(f" ERROR in {name}: {str(query.exception())[:200]}")
        print(" Ctrl+C to stop the consumer")

    def monitor(self, queries, interval=10):
        """Refreshes the dashboard until Ctrl+C, then stops every query."""
        started_at = time.time()
        try:
            while any(query.isActive for query in queries.values()):
                self.print_dashboard(queries, started_at)
                time.sleep(interval)
            self.print_dashboard(queries, started_at)
        except KeyboardInterrupt:
            print("\nStopping the streaming queries...")
        finally:
            for query in queries.values():
                query.stop()
            print("Consumer stopped.")


# ----------------------------------------------------------------------
# Upsert statements ({staging} is replaced by the staging table name)
# ----------------------------------------------------------------------

UPSERT_TRIPS = """
INSERT INTO trips (
    trip_id, passenger_id, driver_id, vehicle_type, pickup_zone, dropoff_zone,
    distance_km, surge_multiplier, payment_method, status, requested_at,
    accepted_at, started_at, completed_at, cancelled_at, cancel_reason,
    estimated_fare_mxn, fare_mxn, tip_mxn, actual_duration_min,
    passenger_rating, last_event_time, updated_at
)
SELECT
    trip_id::uuid, passenger_id, driver_id, vehicle_type, pickup_zone, dropoff_zone,
    distance_km, surge_multiplier, payment_method, status, requested_at,
    accepted_at, started_at, completed_at, cancelled_at, cancel_reason,
    estimated_fare_mxn, fare_mxn, tip_mxn, actual_duration_min,
    passenger_rating, last_event_time, NOW()
FROM {staging}
ON CONFLICT (trip_id) DO UPDATE SET
    driver_id           = COALESCE(EXCLUDED.driver_id, trips.driver_id),
    requested_at        = COALESCE(trips.requested_at, EXCLUDED.requested_at),
    accepted_at         = COALESCE(trips.accepted_at, EXCLUDED.accepted_at),
    started_at          = COALESCE(trips.started_at, EXCLUDED.started_at),
    completed_at        = COALESCE(trips.completed_at, EXCLUDED.completed_at),
    cancelled_at        = COALESCE(trips.cancelled_at, EXCLUDED.cancelled_at),
    cancel_reason       = COALESCE(EXCLUDED.cancel_reason, trips.cancel_reason),
    estimated_fare_mxn  = COALESCE(trips.estimated_fare_mxn, EXCLUDED.estimated_fare_mxn),
    fare_mxn            = COALESCE(EXCLUDED.fare_mxn, trips.fare_mxn),
    tip_mxn             = COALESCE(EXCLUDED.tip_mxn, trips.tip_mxn),
    actual_duration_min = COALESCE(EXCLUDED.actual_duration_min, trips.actual_duration_min),
    passenger_rating    = COALESCE(EXCLUDED.passenger_rating, trips.passenger_rating),
    status = CASE WHEN EXCLUDED.last_event_time >= trips.last_event_time
                  THEN EXCLUDED.status ELSE trips.status END,
    last_event_time = GREATEST(EXCLUDED.last_event_time, trips.last_event_time),
    updated_at = NOW();
"""

UPSERT_ZONE_DEMAND = """
INSERT INTO zone_demand_5min (
    window_start, window_end, zone_id, zone_name, municipality, requests, accepted,
    completed, cancelled, cancel_rate, revenue_mxn, avg_fare_mxn, avg_surge,
    avg_pickup_eta_min, demand_level, updated_at
)
SELECT
    window_start, window_end, zone_id, zone_name, municipality, requests, accepted,
    completed, cancelled, cancel_rate, revenue_mxn, avg_fare_mxn, avg_surge,
    avg_pickup_eta_min, demand_level, NOW()
FROM {staging}
ON CONFLICT (window_start, zone_id) DO UPDATE SET
    requests           = EXCLUDED.requests,
    accepted           = EXCLUDED.accepted,
    completed          = EXCLUDED.completed,
    cancelled          = EXCLUDED.cancelled,
    cancel_rate        = EXCLUDED.cancel_rate,
    revenue_mxn        = EXCLUDED.revenue_mxn,
    avg_fare_mxn       = EXCLUDED.avg_fare_mxn,
    avg_surge          = EXCLUDED.avg_surge,
    avg_pickup_eta_min = EXCLUDED.avg_pickup_eta_min,
    demand_level       = EXCLUDED.demand_level,
    updated_at         = NOW();
"""

UPSERT_DRIVER_EARNINGS = """
INSERT INTO driver_earnings_15min (
    window_start, window_end, driver_id, trips_completed, revenue_mxn, tips_mxn,
    km_driven, avg_passenger_rating, updated_at
)
SELECT
    window_start, window_end, driver_id, trips_completed, revenue_mxn, tips_mxn,
    km_driven, avg_passenger_rating, NOW()
FROM {staging}
ON CONFLICT (window_start, window_end, driver_id) DO UPDATE SET
    trips_completed      = EXCLUDED.trips_completed,
    revenue_mxn          = EXCLUDED.revenue_mxn,
    tips_mxn             = EXCLUDED.tips_mxn,
    km_driven            = EXCLUDED.km_driven,
    avg_passenger_rating = EXCLUDED.avg_passenger_rating,
    updated_at           = NOW();
"""

UPSERT_ROUTE_FLOWS = """
INSERT INTO route_flows_15min (
    window_start, window_end, pickup_zone, dropoff_zone, trips,
    avg_distance_km, avg_fare_mxn, avg_duration_min, updated_at
)
SELECT
    window_start, window_end, pickup_zone, dropoff_zone, trips,
    avg_distance_km, avg_fare_mxn, avg_duration_min, NOW()
FROM {staging}
ON CONFLICT (window_start, pickup_zone, dropoff_zone) DO UPDATE SET
    trips            = EXCLUDED.trips,
    avg_distance_km  = EXCLUDED.avg_distance_km,
    avg_fare_mxn     = EXCLUDED.avg_fare_mxn,
    avg_duration_min = EXCLUDED.avg_duration_min,
    updated_at       = NOW();
"""

UPSERT_TRIP_CYCLE_TIMES = """
INSERT INTO trip_cycle_times (
    trip_id, pickup_zone, dropoff_zone, vehicle_type, requested_at, completed_at,
    total_minutes, actual_duration_min, waiting_minutes, fare_mxn
)
SELECT
    trip_id::uuid, pickup_zone, dropoff_zone, vehicle_type, requested_at, completed_at,
    total_minutes, actual_duration_min, waiting_minutes, fare_mxn
FROM {staging}
ON CONFLICT (trip_id) DO NOTHING;
"""
