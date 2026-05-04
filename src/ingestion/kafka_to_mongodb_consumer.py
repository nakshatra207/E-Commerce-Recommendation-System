"""
Consume Kafka interaction events and persist to MongoDB (NoSQL).
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime

from kafka import KafkaConsumer
from pymongo import MongoClient


def run_consumer(
    bootstrap_servers: str,
    topic: str,
    group_id: str,
    mongo_uri: str,
    mongo_db: str,
    mongo_collection: str,
    max_messages: int | None = None,
) -> int:
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )
    client = MongoClient(mongo_uri)
    collection = client[mongo_db][mongo_collection]

    count = 0
    for message in consumer:
        payload = message.value
        payload["kafka_topic"] = topic
        payload["ingested_at"] = datetime.utcnow().isoformat()
        collection.insert_one(payload)
        count += 1
        if max_messages is not None and count >= max_messages:
            break

    consumer.close()
    client.close()
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description="Consume Kafka events and write to MongoDB")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="user-interactions")
    parser.add_argument("--group-id", default="recsys-mongo-consumer")
    parser.add_argument("--mongo-uri", default="mongodb://localhost:27017")
    parser.add_argument("--mongo-db", default="ecommerce_recsys")
    parser.add_argument("--mongo-collection", default="interactions")
    parser.add_argument("--max-messages", type=int, default=0)
    args = parser.parse_args()

    consumed = run_consumer(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        group_id=args.group_id,
        mongo_uri=args.mongo_uri,
        mongo_db=args.mongo_db,
        mongo_collection=args.mongo_collection,
        max_messages=args.max_messages if args.max_messages > 0 else None,
    )
    print(f"Consumed and stored {consumed} Kafka messages in MongoDB")


if __name__ == "__main__":
    main()
