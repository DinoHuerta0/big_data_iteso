r"""
Ride-sharing producer (Guadalajara Metropolitan Area).

Simulates the full lifecycle of ride-sharing trips and sends every event
to a Kafka topic:

    trip_requested -> trip_accepted -> trip_started -> trip_completed
                   \-> trip_cancelled (by passenger, by driver or no driver)

The simulation runs on an accelerated clock (--time-scale). With the
default value of 10, one real second equals ten simulated seconds, so a
5-minute event-time window closes every ~30 real seconds (good for a demo).

A small percentage of events is sent late (event_time in the past) and a
small percentage is sent twice, so the consumer can demonstrate watermarks
and deduplication.

Usage:
    python producer.py --broker localhost:9092 --topic ride-events
    python producer.py --broker kafka:9093 --topic ride-events   # inside Docker
    python producer.py --dry-run --max-events 20                 # print, no Kafka

Dependencies:
    pip install kafka-python
"""

import argparse
import heapq
import json
import math
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

# ---------------------------------------------------------------------------
# Domain data
# ---------------------------------------------------------------------------

# zone_id: (name, municipality, lat, lon, base_weight)
ZONES = {
    "GDL-CEN": ("Centro Historico", "Guadalajara", 20.6767, -103.3475, 1.4),
    "GDL-CHA": ("Chapultepec", "Guadalajara", 20.6736, -103.3700, 1.3),
    "GDL-PRO": ("Providencia", "Guadalajara", 20.6953, -103.3880, 1.2),
    "GDL-EXP": ("Expo / Minerva", "Guadalajara", 20.6530, -103.3920, 1.0),
    "ZAP-AND": ("Andares", "Zapopan", 20.7100, -103.4120, 1.1),
    "ZAP-CEN": ("Zapopan Centro", "Zapopan", 20.7214, -103.3910, 0.8),
    "ZAP-PSO": ("Plaza del Sol", "Zapopan", 20.6490, -103.4020, 0.9),
    "TLQ-CEN": ("Tlaquepaque Centro", "San Pedro Tlaquepaque", 20.6400, -103.3110, 0.8),
    "TON-CEN": ("Tonala Centro", "Tonala", 20.6240, -103.2340, 0.5),
    "TLJ-CEN": ("Tlajomulco", "Tlajomulco de Zuniga", 20.4730, -103.4440, 0.4),
    "TLQ-ITE": ("ITESO", "San Pedro Tlaquepaque", 20.6080, -103.4150, 0.7),
    "GDL-AIR": ("Aeropuerto GDL", "Tlajomulco de Zuniga", 20.5218, -103.3112, 0.9),
}

# vehicle_type: (probability, fare multiplier)
VEHICLE_TYPES = {"economy": (0.70, 1.00), "comfort": (0.22, 1.35), "xl": (0.08, 1.70)}

PAYMENT_METHODS = {"card": 0.62, "cash": 0.23, "wallet": 0.15}

# Fare model (MXN)
BASE_FARE = 25.0
PER_KM = 6.5
PER_MIN = 1.8
MIN_FARE = 45.0
ROAD_FACTOR = 1.3  # real road distance vs straight line

PASSENGER_CANCEL_P = 0.08
DRIVER_CANCEL_P = 0.04


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def weighted_choice(options):
    """options: dict key -> weight."""
    keys = list(options)
    return random.choices(keys, weights=[options[k] for k in keys], k=1)[0]


def haversine_km(lat1, lon1, lat2, lon2):
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def jitter_point(lat, lon, radius_km=1.2):
    """Random point around a zone centroid."""
    d_lat = random.uniform(-radius_km, radius_km) / 111.0
    d_lon = random.uniform(-radius_km, radius_km) / (111.0 * math.cos(math.radians(lat)))
    return round(lat + d_lat, 6), round(lon + d_lon, 6)


def is_peak(hour):
    return hour in (7, 8, 9, 13, 14, 18, 19, 20)


def surge_for(hour, zone_id):
    surge = 1.0
    if is_peak(hour):
        surge += random.choice([0.0, 0.2, 0.4, 0.6])
    if zone_id in ("GDL-AIR", "ZAP-AND") and random.random() < 0.3:
        surge += 0.3
    if hour >= 23 or hour < 5:
        surge += 0.2
    return round(min(surge, 2.5), 1)


def zone_weights(hour):
    """Demand per pickup zone changes with the hour of the day."""
    weights = {z: v[4] for z, v in ZONES.items()}
    if 6 <= hour <= 10:  # morning: residential areas -> offices / ITESO
        for z in ("TLJ-CEN", "TON-CEN", "TLQ-CEN", "ZAP-CEN"):
            weights[z] *= 1.6
    if 19 <= hour or hour < 3:  # nightlife
        for z in ("GDL-CHA", "ZAP-AND", "GDL-PRO"):
            weights[z] *= 1.8
    if random.random() < 0.1:  # occasional flight arrival wave
        weights["GDL-AIR"] *= 4
    return weights


def iso(ts):
    return ts.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


# ---------------------------------------------------------------------------
# Simulator
# ---------------------------------------------------------------------------

class RideSimulator:

    def __init__(self, n_drivers, n_passengers, time_scale, late_ratio, dup_ratio):
        self.drivers = [f"D{i:04d}" for i in range(1, n_drivers + 1)]
        self.passengers = [f"P{i:05d}" for i in range(1, n_passengers + 1)]
        self.free_drivers = set(self.drivers)
        self.driver_rating = {d: round(random.uniform(4.3, 5.0), 2) for d in self.drivers}
        self.time_scale = time_scale
        self.late_ratio = late_ratio
        self.dup_ratio = dup_ratio
        self.real_start = time.time()
        self.sim_start = datetime.now(timezone.utc)
        self.queue = []  # heap of (sim_time, seq, event_dict)
        self.seq = 0

    # --- clock -------------------------------------------------------------
    def sim_now(self):
        elapsed = (time.time() - self.real_start) * self.time_scale
        return self.sim_start + timedelta(seconds=elapsed)

    def schedule(self, at, event):
        self.seq += 1
        heapq.heappush(self.queue, (at, self.seq, event))

    # --- trip creation -----------------------------------------------------
    def new_trip(self, now):
        local_hour = (now - timedelta(hours=6)).hour  # America/Mexico_City
        pickup_zone = weighted_choice(zone_weights(local_hour))
        dropoff_zone = weighted_choice({z: v[4] for z, v in ZONES.items() if z != pickup_zone})

        p_lat, p_lon = jitter_point(ZONES[pickup_zone][2], ZONES[pickup_zone][3])
        d_lat, d_lon = jitter_point(ZONES[dropoff_zone][2], ZONES[dropoff_zone][3])

        distance_km = round(haversine_km(p_lat, p_lon, d_lat, d_lon) * ROAD_FACTOR, 2)
        avg_speed = random.uniform(14, 22) if is_peak(local_hour) else random.uniform(24, 38)
        duration_min = round(distance_km / avg_speed * 60 + random.uniform(1, 4), 1)

        vehicle_type = weighted_choice({k: v[0] for k, v in VEHICLE_TYPES.items()})
        surge = surge_for(local_hour, pickup_zone)
        fare = (BASE_FARE + PER_KM * distance_km + PER_MIN * duration_min)
        fare = round(max(MIN_FARE, fare * VEHICLE_TYPES[vehicle_type][1] * surge), 2)

        trip = {
            "trip_id": str(uuid.uuid4()),
            "passenger_id": random.choice(self.passengers),
            "driver_id": None,
            "vehicle_type": vehicle_type,
            "pickup_zone": pickup_zone,
            "dropoff_zone": dropoff_zone,
            "pickup_lat": p_lat,
            "pickup_lon": p_lon,
            "dropoff_lat": d_lat,
            "dropoff_lon": d_lon,
            "distance_km": distance_km,
            "estimated_duration_min": duration_min,
            "surge_multiplier": surge,
            "payment_method": weighted_choice(PAYMENT_METHODS),
        }

        self.schedule(now, self.make_event("trip_requested", trip, now,
                                           estimated_fare_mxn=fare))

        # passenger cancels before a driver accepts
        if random.random() < PASSENGER_CANCEL_P:
            t = now + timedelta(minutes=random.uniform(0.5, 3))
            self.schedule(t, {"_action": "cancel", "trip": trip, "reason": "passenger_cancelled"})
            return

        accept_at = now + timedelta(minutes=random.uniform(0.2, 2.0))
        self.schedule(accept_at, {"_action": "accept", "trip": trip, "fare": fare})

    # --- lifecycle actions (executed when their sim time arrives) ----------
    def run_action(self, action, at):
        trip = action["trip"]
        kind = action["_action"]

        if kind == "cancel":
            if trip["driver_id"]:
                self.free_drivers.add(trip["driver_id"])
            return self.make_event("trip_cancelled", trip, at, cancel_reason=action["reason"])

        if kind == "accept":
            if not self.free_drivers:
                return self.make_event("trip_cancelled", trip, at, cancel_reason="no_driver_available")
            driver = random.choice(tuple(self.free_drivers))
            self.free_drivers.discard(driver)
            trip["driver_id"] = driver
            pickup_eta = random.uniform(2, 10)
            if random.random() < DRIVER_CANCEL_P:
                t = at + timedelta(minutes=random.uniform(1, pickup_eta))
                self.schedule(t, {"_action": "cancel", "trip": trip, "reason": "driver_cancelled"})
            else:
                t = at + timedelta(minutes=pickup_eta)
                self.schedule(t, {"_action": "start", "trip": trip, "fare": action["fare"]})
            return self.make_event("trip_accepted", trip, at,
                                   driver_rating=self.driver_rating[driver],
                                   pickup_eta_min=round(pickup_eta, 1))

        if kind == "start":
            real_duration = trip["estimated_duration_min"] * random.uniform(0.85, 1.3)
            t = at + timedelta(minutes=real_duration)
            self.schedule(t, {"_action": "complete", "trip": trip, "fare": action["fare"],
                              "duration": round(real_duration, 1)})
            return self.make_event("trip_started", trip, at)

        if kind == "complete":
            self.free_drivers.add(trip["driver_id"])
            rating = random.choices([5, 4, 3, 2, 1], weights=[62, 25, 8, 3, 2], k=1)[0]
            tip = round(random.choice([0, 0, 0, 10, 15, 20, 30]), 2)
            return self.make_event("trip_completed", trip, at,
                                   fare_mxn=action["fare"], tip_mxn=tip,
                                   actual_duration_min=action["duration"],
                                   passenger_rating=rating)
        raise ValueError(kind)

    # --- event builder -----------------------------------------------------
    @staticmethod
    def make_event(event_type, trip, at, **extra):
        event = {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "event_time": at,
            **trip,
            "estimated_fare_mxn": None,
            "fare_mxn": None,
            "tip_mxn": None,
            "actual_duration_min": None,
            "pickup_eta_min": None,
            "driver_rating": None,
            "passenger_rating": None,
            "cancel_reason": None,
        }
        event.update(extra)
        return event

    # --- main step ---------------------------------------------------------
    def due_events(self):
        """Return every event whose simulated time has already arrived."""
        now = self.sim_now()
        out = []
        while self.queue and self.queue[0][0] <= now:
            at, _, item = heapq.heappop(self.queue)
            event = self.run_action(item, at) if "_action" in item else item
            out.extend(self.with_noise(event))
        return out

    def with_noise(self, event):
        """Late arrivals and duplicates, to exercise watermarks and dedup."""
        if random.random() < self.late_ratio:
            event["event_time"] -= timedelta(minutes=random.uniform(1, 8))
            event["is_late"] = True
        else:
            event["is_late"] = False
        event["event_time"] = iso(event["event_time"])
        events = [event]
        if random.random() < self.dup_ratio:
            events.append(dict(event))  # same event_id -> duplicate
        return events


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def parse_args():
    p = argparse.ArgumentParser(description="Ride-sharing Kafka producer")
    p.add_argument("--broker", default="localhost:9092",
                   help="localhost:9092 from your PC, kafka:9093 inside Docker")
    p.add_argument("--topic", default="ride-events")
    p.add_argument("--rate", type=float, default=2.0,
                   help="new trip requests per real second")
    p.add_argument("--time-scale", type=float, default=10.0,
                   help="simulated seconds per real second")
    p.add_argument("--drivers", type=int, default=500)
    p.add_argument("--passengers", type=int, default=5000)
    p.add_argument("--late-ratio", type=float, default=0.03)
    p.add_argument("--dup-ratio", type=float, default=0.02)
    p.add_argument("--max-events", type=int, default=0, help="0 = run forever")
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--dry-run", action="store_true", help="print events instead of sending")
    return p.parse_args()


def build_producer(bootstrap_servers):
    from kafka import KafkaProducer
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=5,
        linger_ms=20,
    )


def main():
    args = parse_args()
    if args.seed is not None:
        random.seed(args.seed)

    sim = RideSimulator(args.drivers, args.passengers, args.time_scale,
                        args.late_ratio, args.dup_ratio)
    producer = None if args.dry_run else build_producer(args.broker)

    tick = 0.1  # seconds
    sent = 0
    print(f"Producing to topic '{args.topic}' | rate={args.rate}/s | time_scale=x{args.time_scale}")
    try:
        while True:
            # Poisson-like arrivals: expected rate * tick requests per tick
            expected = args.rate * tick
            n_new = int(expected) + (1 if random.random() < expected % 1 else 0)
            for _ in range(n_new):
                sim.new_trip(sim.sim_now())

            for event in sim.due_events():
                if args.dry_run:
                    print(json.dumps(event))
                else:
                    # key = trip_id -> every event of a trip goes to the same
                    # partition, so its lifecycle stays ordered
                    producer.send(args.topic, key=event["trip_id"], value=event)
                sent += 1
                if sent % 100 == 0 and not args.dry_run:
                    print(f"{sent} events sent | in-flight={len(sim.queue)} "
                          f"| free drivers={len(sim.free_drivers)}")
                if args.max_events and sent >= args.max_events:
                    return
            time.sleep(tick)
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        if producer:
            producer.flush()
            producer.close()
        print(f"Total events sent: {sent}")


if __name__ == "__main__":
    main()
