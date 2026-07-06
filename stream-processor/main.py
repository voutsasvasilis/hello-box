import argparse
import json
import os
import time
from datetime import datetime
from typing import Any, Dict, Tuple

import boto3
import clickhouse_connect
from dateutil import parser as date_parser
from kafka import KafkaConsumer, KafkaProducer


KAFKA_BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
KAFKA_INPUT_TOPIC = os.environ["KAFKA_INPUT_TOPIC"]
KAFKA_DEAD_LETTER_TOPIC = os.environ["KAFKA_DEAD_LETTER_TOPIC"]
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "cyber-range-processor")

CLICKHOUSE_HOST = os.environ["CLICKHOUSE_HOST"]
CLICKHOUSE_PORT = os.environ["CLICKHOUSE_PORT"]
CLICKHOUSE_USER = os.environ["CLICKHOUSE_USER"]
CLICKHOUSE_PASSWORD = os.environ["CLICKHOUSE_PASSWORD"]

MINIO_ENDPOINT = os.environ["MINIO_ENDPOINT"]
MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]
RAW_BUCKET = os.getenv("RAW_BUCKET", "raw-events")
REJECTED_BUCKET = os.getenv("REJECTED_BUCKET", "rejected-events")

VALID_EVENT_TYPES = {
    "user_registered",
    "lab_started",
    "machine_spawned",
    "vpn_connected",
    "flag_submitted",
    "hint_used",
    "challenge_completed",
    "writeup_viewed",
}
VALID_DIFFICULTIES = {"easy", "medium", "hard", "insane"}
REQUIRED_FIELDS = [
    "event_id",
    "event_type",
    "user_id",
    "team_id",
    "machine_id",
    "difficulty",
    "is_correct",
    "points",
    "event_ts",
]


def wait_for_kafka(max_attempts: int = 45, sleep_seconds: int = 2) -> None:
    print("Waiting for Kafka from stream processor...")

    for attempt in range(1, max_attempts + 1):
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id=f"{KAFKA_CONSUMER_GROUP}-healthcheck",
                enable_auto_commit=False,
                auto_offset_reset="earliest",
                consumer_timeout_ms=1000,
                request_timeout_ms=10000,
            )
            consumer.close()
            print("Kafka is ready for stream processor.")
            return
        except Exception as exc:
            print(f"Kafka not ready yet. Attempt {attempt}/{max_attempts}. {exc}")
            time.sleep(sleep_seconds)

    raise RuntimeError("Kafka was not reachable after waiting.")


def validate_event(raw_value: bytes) -> Tuple[bool, Dict[str, Any], str]:
    raw_text = raw_value.decode("utf-8")

    try:
        event = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        return False, {"raw_event": raw_text}, f"Invalid JSON: {exc}"

    for field in REQUIRED_FIELDS:
        if field not in event:
            return False, {"raw_event": raw_text}, f"Missing required field: {field}"

    if not event["event_id"]:
        return False, {"raw_event": raw_text}, "event_id is empty"

    if not event["user_id"]:
        return False, {"raw_event": raw_text}, "user_id is empty"

    if event["event_type"] not in VALID_EVENT_TYPES:
        return False, {"raw_event": raw_text}, f"Invalid event_type: {event['event_type']}"

    if event["difficulty"] not in VALID_DIFFICULTIES:
        return False, {"raw_event": raw_text}, f"Invalid difficulty: {event['difficulty']}"

    if int(event["points"]) < 0:
        return False, {"raw_event": raw_text}, "points cannot be negative"

    event_ts = date_parser.parse(event["event_ts"]).replace(tzinfo=None)

    clean_event = {
        "event_id": str(event["event_id"]),
        "event_type": str(event["event_type"]),
        "user_id": str(event["user_id"]),
        "team_id": str(event["team_id"]),
        "machine_id": str(event["machine_id"]),
        "difficulty": str(event["difficulty"]),
        "is_correct": 1 if bool(event["is_correct"]) else 0,
        "points": int(event["points"]),
        "event_ts": event_ts,
        "raw_event": raw_text,
    }

    return True, clean_event, ""


def write_valid_to_clickhouse(client, event: Dict[str, Any], message) -> None:
    client.insert(
        "cyber_range.raw_user_events",
        [
            [
                event["event_id"],
                event["event_type"],
                event["user_id"],
                event["team_id"],
                event["machine_id"],
                event["difficulty"],
                event["is_correct"],
                event["points"],
                event["event_ts"],
                message.topic,
                message.partition,
                message.offset,
            ]
        ],
        column_names=[
            "event_id",
            "event_type",
            "user_id",
            "team_id",
            "machine_id",
            "difficulty",
            "is_correct",
            "points",
            "event_ts",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
        ],
    )


def write_invalid_to_clickhouse(client, raw_event: str, error_message: str, message) -> None:
    client.insert(
        "cyber_range.dead_letter_events",
        [
            [
                raw_event,
                error_message,
                message.topic,
                message.partition,
                message.offset,
                datetime.utcnow(),
            ]
        ],
        column_names=[
            "raw_event",
            "error_message",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "created_at",
        ],
    )


def write_valid_to_minio(s3, event: Dict[str, Any]) -> None:
    event_ts = event["event_ts"]
    key = (
        f"year={event_ts.year}/month={event_ts.month:02d}/day={event_ts.day:02d}/"
        f"{event['event_id']}.json"
    )
    s3.put_object(
        Bucket=RAW_BUCKET,
        Key=key,
        Body=event["raw_event"].encode("utf-8"),
        ContentType="application/json",
    )


def write_invalid_to_minio(s3, raw_event: str, error_message: str) -> None:
    now = datetime.utcnow()
    key = (
        f"year={now.year}/month={now.month:02d}/day={now.day:02d}/"
        f"rejected_{now.strftime('%H%M%S_%f')}.json"
    )
    payload = {
        "raw_event": raw_event,
        "error_message": error_message,
        "created_at": now.isoformat(),
    }
    s3.put_object(
        Bucket=REJECTED_BUCKET,
        Key=key,
        Body=json.dumps(payload).encode("utf-8"),
        ContentType="application/json",
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-messages", type=int, default=0, help="0 means run forever")
    args = parser.parse_args()

    print("Starting Kafka stream processor...")
    print(f"Input topic: {KAFKA_INPUT_TOPIC}")
    print(f"Dead-letter topic: {KAFKA_DEAD_LETTER_TOPIC}")

    wait_for_kafka()

    consumer_kwargs = {
        "bootstrap_servers": KAFKA_BOOTSTRAP_SERVERS,
        "group_id": KAFKA_CONSUMER_GROUP,
        "auto_offset_reset": "earliest",
        "enable_auto_commit": False,
        "value_deserializer": lambda value: value,
        "request_timeout_ms": 10000,
    }
    if args.max_messages > 0:
        consumer_kwargs["consumer_timeout_ms"] = 1000

    consumer = KafkaConsumer(KAFKA_INPUT_TOPIC, **consumer_kwargs)

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda value: value.encode("utf-8"),
        acks="all",
        request_timeout_ms=10000,
    )

    clickhouse = clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
    )

    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )

    processed = 0

    for message in consumer:
        is_valid, payload, error_message = validate_event(message.value)

        if is_valid:
            write_valid_to_clickhouse(clickhouse, payload, message)
            write_valid_to_minio(s3, payload)
            print(f"VALID event_id={payload['event_id']} offset={message.offset}")
        else:
            raw_event = payload.get("raw_event", str(message.value))
            write_invalid_to_clickhouse(clickhouse, raw_event, error_message, message)
            write_invalid_to_minio(s3, raw_event, error_message)
            producer.send(
                KAFKA_DEAD_LETTER_TOPIC,
                key="invalid",
                value={
                    "raw_event": raw_event,
                    "error_message": error_message,
                    "source_topic": message.topic,
                    "source_partition": message.partition,
                    "source_offset": message.offset,
                    "created_at": datetime.utcnow().isoformat(),
                },
            )
            producer.flush()
            print(f"INVALID offset={message.offset} reason={error_message}")

        consumer.commit()
        processed += 1

        if args.max_messages > 0 and processed >= args.max_messages:
            break

    consumer.close()
    producer.close()
    print(f"Stream processor stopped after processing {processed} messages.")


if __name__ == "__main__":
    main()
