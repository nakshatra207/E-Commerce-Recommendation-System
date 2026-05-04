"""
Transform Amazon Sale Report dataset into recommender-ready raw tables.

This adapter converts `Amazon Sale Report.csv` into:
- data/raw/products.csv
- data/raw/user_interactions.csv
- data/raw/users.csv
"""

from __future__ import annotations

import argparse
import os
from typing import Tuple

import pandas as pd


def _normalize_interaction_type(status_value: str) -> Tuple[str, float]:
    """Map Amazon order status into recommender interaction + implicit rating."""
    status = str(status_value).strip().lower()

    if "delivered" in status:
        return "purchase", 5.0
    if "shipped" in status:
        return "purchase", 4.0
    if "cancel" in status:
        return "view", 2.0
    if "pending" in status:
        return "cart", 3.0
    return "click", 3.5


def _clean_source_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Normalize source columns and filter invalid rows."""
    cleaned = df.copy()
    cleaned.columns = [c.strip() for c in cleaned.columns]

    # Keep only rows with usable product and date references.
    cleaned = cleaned.dropna(subset=["Date"])

    # Prefer ASIN as product_id, then SKU.
    cleaned["product_id"] = cleaned["ASIN"].fillna(cleaned["SKU"]).astype(str).str.strip()
    cleaned = cleaned[cleaned["product_id"].ne("") & cleaned["product_id"].ne("nan")]

    # Stable pseudo-user from location + channel because source has no direct customer id.
    cleaned["user_key"] = (
        cleaned["ship-city"].fillna("unknown").astype(str).str.strip().str.lower()
        + "|"
        + cleaned["ship-state"].fillna("unknown").astype(str).str.strip().str.lower()
        + "|"
        + cleaned["ship-postal-code"].fillna("unknown").astype(str).str.strip().str.lower()
        + "|"
        + cleaned["Sales Channel"].fillna("unknown").astype(str).str.strip().str.lower()
    )
    cleaned["user_id"] = "user_" + cleaned["user_key"].astype("category").cat.codes.astype(str).str.zfill(6)

    # Timestamp conversion.
    cleaned["timestamp"] = pd.to_datetime(cleaned["Date"], format="%m-%d-%y", errors="coerce")
    cleaned = cleaned.dropna(subset=["timestamp"])

    cleaned["price"] = pd.to_numeric(cleaned["Amount"], errors="coerce")
    cleaned["qty"] = pd.to_numeric(cleaned["Qty"], errors="coerce").fillna(1).clip(lower=1)
    return cleaned


def build_products(cleaned: pd.DataFrame) -> pd.DataFrame:
    """Create deduplicated products table expected by cleaner/API."""
    products = (
        cleaned.sort_values("timestamp")
        .drop_duplicates(subset=["product_id"], keep="last")
        .loc[:, ["product_id", "Category", "Style", "Fulfilment", "price", "Size", "timestamp"]]
        .rename(
            columns={
                "Category": "category",
                "Style": "subcategory",
                "Fulfilment": "brand",
                "Size": "features",
                "timestamp": "created_at",
            }
        )
    )
    products["category"] = products["category"].fillna("unknown").astype(str).str.lower().str.strip()
    products["subcategory"] = products["subcategory"].fillna("unknown").astype(str).str.lower().str.strip()
    products["brand"] = products["brand"].fillna("unknown").astype(str).str.lower().str.strip()
    products["description"] = (
        "amazon " + products["category"].fillna("item") + " - " + products["subcategory"].fillna("style")
    )
    products["price"] = products["price"].fillna(products["price"].median()).clip(lower=1)
    products["created_at"] = pd.to_datetime(products["created_at"], errors="coerce")
    return products[
        [
            "product_id",
            "category",
            "subcategory",
            "brand",
            "price",
            "description",
            "features",
            "created_at",
        ]
    ]


def build_interactions(cleaned: pd.DataFrame) -> pd.DataFrame:
    """Create interaction rows from transaction records."""
    interaction_pairs = cleaned["Status"].apply(_normalize_interaction_type)
    interactions = cleaned.copy()
    interactions["interaction_type"] = interaction_pairs.map(lambda x: x[0])
    interactions["rating"] = interaction_pairs.map(lambda x: x[1])
    interactions["session_id"] = interactions["Order ID"].fillna("order_unknown").astype(str).str.strip()
    interactions["device_type"] = interactions["Sales Channel"].fillna("unknown").astype(str).str.lower().str.strip()
    interactions["price"] = interactions["price"].fillna(0).clip(lower=0)

    return interactions[
        [
            "user_id",
            "product_id",
            "interaction_type",
            "rating",
            "timestamp",
            "session_id",
            "device_type",
            "price",
        ]
    ]


def build_users(cleaned: pd.DataFrame) -> pd.DataFrame:
    """Create lightweight user profile table."""
    users = (
        cleaned.sort_values("timestamp")
        .drop_duplicates(subset=["user_id"], keep="last")
        .loc[:, ["user_id", "ship-state", "ship-city", "timestamp"]]
        .rename(columns={"ship-state": "region", "ship-city": "city", "timestamp": "created_at"})
    )
    users["preferred_categories"] = "[]"
    users["price_sensitivity"] = 0.5
    users["activity_level"] = "medium"
    return users[
        ["user_id", "preferred_categories", "price_sensitivity", "activity_level", "region", "city", "created_at"]
    ]


def convert_amazon_sales(input_csv: str, output_dir: str) -> None:
    """Run conversion from Amazon sales report to project raw data."""
    source = pd.read_csv(input_csv, low_memory=False)
    cleaned = _clean_source_frame(source)

    products = build_products(cleaned)
    interactions = build_interactions(cleaned)
    users = build_users(cleaned)

    os.makedirs(output_dir, exist_ok=True)
    products.to_csv(os.path.join(output_dir, "products.csv"), index=False)
    interactions.to_csv(os.path.join(output_dir, "user_interactions.csv"), index=False)
    users.to_csv(os.path.join(output_dir, "users.csv"), index=False)

    print("Amazon sales conversion complete")
    print(f"users: {len(users)}")
    print(f"products: {len(products)}")
    print(f"interactions: {len(interactions)}")
    print(f"output_dir: {output_dir}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Convert Amazon Sale Report CSV to project raw schema.")
    parser.add_argument(
        "--input",
        default="Amazon Sale Report.csv",
        help="Path to Amazon Sale Report CSV file",
    )
    parser.add_argument(
        "--output-dir",
        default="data/raw",
        help="Directory for generated raw CSV files",
    )
    args = parser.parse_args()
    convert_amazon_sales(args.input, args.output_dir)


if __name__ == "__main__":
    main()
