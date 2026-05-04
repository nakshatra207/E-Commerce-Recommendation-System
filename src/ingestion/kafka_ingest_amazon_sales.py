"""
Kafka ingestion pipeline for Amazon Sale Report dataset.

Reads the local CSV and publishes normalized interaction events to Kafka.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer


def _build_event(row: pd.Series) -> dict:
    status = str(row.get("Status", "")).strip().lower()
    if "delivered" in status or "shipped" in status:
        interaction_type = "purchase"
        rating = 5.0
    elif "cancel" in status:
        interaction_type = "view"
        rating = 2.0
    else:
        interaction_type = "click"
        rating = 3.0

    asin = str(row.get("ASIN") or "").strip()
    sku = str(row.get("SKU") or "").strip()
    product_id = asin or sku

    if not product_id:
        return {}

    state = str(row.get("ship-state") or "unknown").strip().lower()
    city = str(row.get("ship-city") or "unknown").strip().lower()
    pin = str(row.get("ship-postal-code") or "unknown").strip().lower()
    channel = str(row.get("Sales Channel ") or row.get("Sales Channel") or "unknown").strip().lower()
    user_id = f"user_{abs(hash(f'{city}|{state}|{pin}|{channel}')) % 10_000_000:07d}"

    return {
        "user_id": user_id,
        "product_id": product_id,
        "interaction_type": interaction_type,
        "rating": rating,
        "session_id": str(row.get("Order ID") or "unknown"),
        "device_type": channel,
        "price": float(pd.to_numeric(row.get("Amount"), errors="coerce") or 0.0),
        "timestamp": str(row.get("Date") or ""),
        "source": "Amazon Sale Report.csv",
    }


def publish_dataset(csv_path: Path, bootstrap_servers: str, topic: str, limit: int | None = None) -> int:
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    frame = pd.read_csv(csv_path, low_memory=False)
    if limit is not None and limit > 0:
        frame = frame.head(limit)

    sent = 0
    for _, row in frame.iterrows():
        event = _build_event(row)
        if not event:
            continue
        producer.send(topic, event)
        sent += 1

    producer.flush()
    producer.close()
    return sent


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish Amazon sales interactions to Kafka")
    parser.add_argument("--input", default="Amazon Sale Report.csv", help="Path to source CSV")
    parser.add_argument("--bootstrap-servers", default="localhost:9092", help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="user-interactions", help="Kafka topic name")
    parser.add_argument("--limit", type=int, default=0, help="Optional row limit for quick tests")
    args = parser.parse_args()

    sent = publish_dataset(
        csv_path=Path(args.input),
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        limit=args.limit if args.limit > 0 else None,
    )
    print(f"Published {sent} events to topic '{args.topic}'")


if __name__ == "__main__":
    main()
