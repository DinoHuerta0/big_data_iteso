# Final Project Part II — Ride-sharing Stream Processing

Kafka → Spark Structured Streaming → PostgreSQL

The producer simulates a ride-sharing platform in the Guadalajara Metropolitan Area
(Python + kafka-python). The consumer, written in PySpark Structured Streaming, processes
the events with watermarks, deduplication, tumbling and sliding windows, a stream-static
join and a stream-stream join, then upserts the results into PostgreSQL.

## Files

| File (relative to `spark/`; the rest are in `notebooks/project/project_1/`) | Purpose |
|---|---|
| `src/victorhuerta/producer.py` | Kafka producer: trip lifecycle events, JSON, key = `trip_id` |
| `src/victorhuerta/ride_stream_utils.py` | `RideSharingStream` class: every transformation and the PostgreSQL sink |
| `consumer.ipynb` | Only calls the methods of `RideSharingStream` |
| `sql/schema.sql` | PostgreSQL tables (PKs, FKs, CHECK constraints) + zones dimension |
| `sql/validation_queries.sql` | Queries to validate the persisted data |
| `.env.example` | Template for credentials (`.env` is ignored by Git) |

## How to run

All commands run against the course containers (`spark-notebook`, `kafka`, `postgres-iteso`).

**1. Create the tables**

```bash
cd spark/notebooks/project/project_1/sql
docker cp schema.sql postgres-iteso:/tmp/schema.sql
docker exec -i postgres-iteso psql -U postgres -d dbiteso -v ON_ERROR_STOP=1 -f //tmp/schema.sql
```

**2. Create the topic with 3 partitions (before starting the consumer)**

```bash
docker exec -it <kafka-container> kafka-topics.sh --create --topic ride-events \
  --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
```

The consumer fails with `UnknownTopicOrPartitionException` if the topic does not exist yet.
Alternatively, start the producer first: Kafka creates the topic automatically with 1 partition.

**3. Credentials**

Copy `.env.example` as `.env` in the same folder and write the PostgreSQL password.

**4. Start the producer** (from a terminal in Jupyter inside `spark-notebook`)

```bash
pip install kafka-python
python /opt/spark/work-dir/src/victorhuerta/producer.py --broker kafka:9093 --topic ride-events
```

From your PC (outside Docker) use `--broker localhost:9092`.

Useful options: `--rate 2` (requests per second), `--time-scale 10` (1 real second =
10 simulated seconds), `--late-ratio 0.03`, `--dup-ratio 0.02`, `--dry-run`.

**5. Start the consumer**

Open `consumer.ipynb` and run the cells in order. Re-run the "Monitor" cell to see the
progress and the watermark of every query.

**6. Validate in PostgreSQL**

```bash
docker exec -it postgres-iteso psql -U postgres -d dbiteso
```

Then run the queries in `sql/validation_queries.sql`.

## Streaming queries

| Query | Technique | Table |
|---|---|---|
| trips | watermark + `dropDuplicates`, per-trip state collapsed in `foreachBatch` | `trips` |
| zone_demand_5min | tumbling window 5 min + stream-static join with `zones` | `zone_demand_5min` |
| driver_earnings_15min | sliding window 15 min every 5 min | `driver_earnings_15min` |
| route_flows_15min | tumbling window 15 min, origin → destination | `route_flows_15min` |
| trip_cycle_times | stream-stream inner join with watermarks + time-range condition | `trip_cycle_times` |

Upserts: each micro-batch is written to a staging table with JDBC and then merged with
`INSERT ... SELECT ... ON CONFLICT ... DO UPDATE`, executed through the same PostgreSQL
JDBC driver that Spark uses.

## Demo (no code on screen)

Stop the notebook queries first (last cell): both consumers would share the same checkpoints.

| Window | Command |
|---|---|
| 1. Producer | `docker exec -it <spark-notebook> python3 /opt/spark/work-dir/src/victorhuerta/producer.py --broker kafka:9093 --topic ride-events` |
| 2. Consumer dashboard | `docker exec -it <spark-notebook> python3 /opt/spark/work-dir/src/victorhuerta/consumer.py` |
| 3. PostgreSQL live view | `docker cp sql/demo_watch.sql postgres-iteso:/tmp/demo_watch.sql` then `docker exec -it postgres-iteso psql -U postgres -d dbiteso -f /tmp/demo_watch.sql` |
| 4. Spark UI | `http://localhost:4040` → Structured Streaming tab |
