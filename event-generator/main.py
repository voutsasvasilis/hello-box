import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer


KAFKA_BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
KAFKA_TOPIC = os.environ["KAFKA_TOPIC"]

EVENT_TYPES = [
    "user_registered",
    "lab_started",
    "machine_spawned",
    "vpn_connected",
    "flag_submitted",
    "hint_used",
    "challenge_completed",
    "writeup_viewed",
]

DIFFICULTIES = ["easy", "medium", "hard", "insane"]
MACHINES = ["machine1", "machine2", "machine3", "machine4", "machine5", "machine6", "machine7", "machine8"]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def create_producer(max_attempts: int = 45):
    print("Connecting to Kafka producer...")
    for attempt in range(1, max_attempts + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                key_serializer=lambda value: value.encode("utf-8"),
                acks="all", # kafka approved
                retries=5,
                request_timeout_ms=10000,
            )
            print("Kafka producer connected.")
            return producer
        except Exception as exc:
            print(f"Kafka not ready yet. Attempt {attempt}/{max_attempts}. {exc}")
            time.sleep(2)

    raise RuntimeError("Kafka was not reachable after waiting.")


def generate_event() -> dict:
    event_type = random.choice(EVENT_TYPES)
    is_correct = False
    points = 0

    if event_type == "flag_submitted":
        is_correct = random.random() < 0.65
        points = random.choice([10, 20, 30, 40]) if is_correct else 0

    if event_type == "challenge_completed":
        is_correct = True
        points = random.choice([20, 30, 40, 50])

    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "user_id": f"u_{random.randint(1, 500)}",
        "team_id": f"t_{random.randint(1, 50)}",
        "machine_id": random.choice(MACHINES),
        "difficulty": random.choice(DIFFICULTIES),
        "is_correct": is_correct,
        "points": points,
        "event_ts": utc_now_iso(),
    }


def generate_bad_event() -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "flag_submitted",
        "user_id": None,
        "points": -100,
        "event_ts": utc_now_iso(),
    }


def publish_events(total_events: int, sleep_seconds: float, bad_event_rate: float) -> None:
    producer = create_producer()

    print(f"Publishing {total_events} events to Kafka topic {KAFKA_TOPIC}")

    for i in range(total_events):
        event = generate_bad_event() if random.random() < bad_event_rate else generate_event()
        key = event.get("user_id") or "unknown-user"

        future = producer.send(KAFKA_TOPIC, key=key, value=event)
        metadata = future.get(timeout=20)

        print(
            f"Published {i + 1}/{total_events}: "
            f"topic={metadata.topic} partition={metadata.partition} offset={metadata.offset} "
            f"event_type={event.get('event_type')}"
        )

        if sleep_seconds > 0:
            time.sleep(sleep_seconds)

    producer.flush()
    producer.close()
    print("Finished publishing events.")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=200)
    parser.add_argument("--sleep", type=float, default=0.0)
    parser.add_argument("--bad-event-rate", type=float, default=0.05)
    args = parser.parse_args()

    publish_events(
        total_events=args.events,
        sleep_seconds=args.sleep,
        bad_event_rate=args.bad_event_rate,
    )


if __name__ == "__main__":
    main()
