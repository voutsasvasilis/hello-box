import os
import time

import boto3
import clickhouse_connect
from botocore.exceptions import ClientError
from kafka.admin import KafkaAdminClient, NewTopic


KAFKA_BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
KAFKA_TOPIC = os.environ["KAFKA_TOPIC"]
KAFKA_DEAD_LETTER_TOPIC = os.environ["KAFKA_DEAD_LETTER_TOPIC"]

CLICKHOUSE_HOST = os.environ["CLICKHOUSE_HOST"]
CLICKHOUSE_PORT = int(os.environ["CLICKHOUSE_PORT"])
CLICKHOUSE_USER = os.environ["CLICKHOUSE_USER"]
CLICKHOUSE_PASSWORD = os.environ["CLICKHOUSE_PASSWORD"]

MINIO_ENDPOINT = os.environ["MINIO_ENDPOINT"]
MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]
RAW_BUCKET = os.getenv("RAW_BUCKET", "raw-events")
REJECTED_BUCKET = os.getenv("REJECTED_BUCKET", "rejected-events")
LEGACY_BUCKET = os.getenv("LEGACY_BUCKET", "legacy-snowflake-export")


def wait_for_kafka(max_attempts: int = 45, sleep_seconds: int = 2) -> None:
    print("Waiting for Kafka...")

    for attempt in range(1, max_attempts + 1):
        try:
            admin = KafkaAdminClient(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                client_id="setup-healthcheck",
                request_timeout_ms=5000,
            )
            admin.close()
            print("Kafka is ready.")
            return
        except Exception as exc:
            print(f"Kafka not ready yet. Attempt {attempt}/{max_attempts}. {exc}")
            time.sleep(sleep_seconds)

    raise RuntimeError("Kafka did not become ready in time.")


def create_kafka_topics() -> None:
    print("Creating Kafka topics...")

    admin = KafkaAdminClient(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        client_id="cyber-range-setup",
        request_timeout_ms=10000,
    )

    existing_topics = set(admin.list_topics())
    requested_topics = [
        NewTopic(name=KAFKA_TOPIC, num_partitions=3, replication_factor=1),
        NewTopic(name=KAFKA_DEAD_LETTER_TOPIC, num_partitions=3, replication_factor=1),
    ]
    topics_to_create = [topic for topic in requested_topics if topic.name not in existing_topics]

    if not topics_to_create:
        print("Kafka topics already exist.")
        admin.close()
        return

    try:
        admin.create_topics(new_topics=topics_to_create, validate_only=False)
        print("Kafka topics created.")
    except Exception as exc:
        print(f"Kafka topic creation skipped or already exists: {exc}")
    finally:
        admin.close()


def create_minio_buckets() -> None:
    print("Creating MinIO buckets...")

    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )

    for bucket in [RAW_BUCKET, REJECTED_BUCKET, LEGACY_BUCKET]:
        try:
            s3.create_bucket(Bucket=bucket)
            print(f"Created bucket: {bucket}")
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                print(f"Bucket already exists: {bucket}")
            else:
                raise


def create_clickhouse_tables() -> None:
    print("Creating ClickHouse database and tables...")

    client = clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
    )

    client.command("CREATE DATABASE IF NOT EXISTS cyber_range")

    client.command(
        """
        CREATE TABLE IF NOT EXISTS cyber_range.raw_user_events
        (
            event_id String,
            event_type String,
            user_id String,
            team_id String,
            machine_id String,
            difficulty String,
            is_correct UInt8,
            points Int32,
            event_ts DateTime,
            kafka_topic String,
            kafka_partition Int32,
            kafka_offset Int64,
            ingested_at DateTime DEFAULT now()
        )
        ENGINE = MergeTree
        ORDER BY (event_ts, team_id, user_id, event_type)
        """
    )

    client.command(
        """
        CREATE TABLE IF NOT EXISTS cyber_range.dead_letter_events
        (
            raw_event String,
            error_message String,
            kafka_topic String,
            kafka_partition Int32,
            kafka_offset Int64,
            created_at DateTime DEFAULT now()
        )
        ENGINE = MergeTree
        ORDER BY created_at
        """
    )

    client.command(
        """
        CREATE TABLE IF NOT EXISTS cyber_range.realtime_team_scores
        (
            team_id String,
            total_score Int64,
            updated_at DateTime
        )
        ENGINE = MergeTree
        ORDER BY (updated_at, team_id)
        """
    )

    client.command(
        """
        CREATE TABLE IF NOT EXISTS cyber_range.user_features
        (
            user_id String,
            total_points Int64,
            completed_challenges Int64,
            failed_flags Int64,
            hints_used Int64,
            last_active_ts DateTime,
            updated_at DateTime
        )
        ENGINE = ReplacingMergeTree(updated_at)
        ORDER BY user_id
        """
    )

    print("ClickHouse tables created.")


def main() -> None:
    print("Starting local setup...")
    wait_for_kafka()
    create_kafka_topics()
    create_minio_buckets()
    create_clickhouse_tables()
    print("Local setup completed successfully.")


if __name__ == "__main__":
    main()
