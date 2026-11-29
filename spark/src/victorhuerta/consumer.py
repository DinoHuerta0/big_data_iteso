"""
Ride-sharing consumer (terminal version for the demo)
=====================================================
Final Project Part II | Big Data Engineering | ITESO

Same pipeline as consumer.ipynb, but runs from a terminal and shows a live
dashboard instead of notebook cells. Every method lives in ride_stream_utils.py.

Usage (inside the spark-notebook container):
    python3 /opt/spark/work-dir/src/victorhuerta/consumer.py
    python3 /opt/spark/work-dir/src/victorhuerta/consumer.py --keep-checkpoints
"""

import argparse
import os

from victorhuerta.spark_utils import SparkUtils
from victorhuerta.ride_stream_utils import RideSharingStream, load_env

KAFKA_CONNECTOR = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3"
POSTGRES_JAR = "/opt/spark/work-dir/notebooks/jars/postgresql-42.7.13.jar"
DEFAULT_ENV = "/opt/spark/work-dir/notebooks/project/project_1/.env"


def parse_args():
    p = argparse.ArgumentParser(description="Ride-sharing Spark Structured Streaming consumer")
    p.add_argument("--env", default=DEFAULT_ENV, help="path of the .env file")
    p.add_argument("--refresh", type=int, default=10, help="dashboard refresh in seconds")
    p.add_argument("--keep-checkpoints", action="store_true",
                   help="resume from the last checkpoint instead of starting from zero")
    return p.parse_args()


def main():
    args = parse_args()
    load_env(args.env)

    su = SparkUtils("Final Project - Ride Sharing Streaming",
                    "local[*]",
                    spark_jars=POSTGRES_JAR,
                    spark_packages=KAFKA_CONNECTOR)
    su.spark.conf.set("spark.sql.session.timeZone", "UTC")
    su.spark.sparkContext.setLogLevel("ERROR")

    db_properties = {
        "user": os.environ["PG_USER"],
        "password": os.environ["PG_PASSWORD"],
        "driver": "org.postgresql.Driver"
    }

    rs = RideSharingStream(
        spark=su.spark,
        kafka_bootstrap=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9093"),
        topic=os.environ.get("KAFKA_TOPIC", "ride-events"),
        jdbc_url=os.environ["PG_JDBC_URL"],
        db_properties=db_properties,
        checkpoint_dir=os.environ.get("CHECKPOINT_DIR", "/opt/spark/work-dir/checkpoints/ride_sharing"),
        watermark="5 minutes",
        starting_offsets="latest",
        trigger="10 seconds"
    )
    rs.verbose = False  # the dashboard replaces the per-batch prints

    if not args.keep_checkpoints:
        rs.clean_checkpoints()

    events_df = rs.parse_events(rs.read_kafka())
    zones_df = rs.read_zones()
    queries = rs.start_all(events_df, zones_df)

    rs.monitor(queries, interval=args.refresh)
    su.spark.stop()


if __name__ == "__main__":
    main()
