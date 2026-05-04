"""
Load curated recommendation data to Snowflake.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd
import snowflake.connector


def load_csv_to_snowflake(
    csv_path: Path,
    table_name: str,
    account: str,
    user: str,
    password: str,
    warehouse: str,
    database: str,
    schema: str,
    role: str | None = None,
) -> None:
    df = pd.read_csv(csv_path, low_memory=False)
    conn = snowflake.connector.connect(
        account=account,
        user=user,
        password=password,
        warehouse=warehouse,
        database=database,
        schema=schema,
        role=role,
    )
    cursor = conn.cursor()
    try:
        cursor.execute(f"CREATE TABLE IF NOT EXISTS {table_name} (payload VARIANT)")
        for _, row in df.iterrows():
            payload = row.to_json()
            cursor.execute(f"INSERT INTO {table_name}(payload) SELECT PARSE_JSON(%s)", (payload,))
        conn.commit()
    finally:
        cursor.close()
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Load local CSV to Snowflake VARIANT table")
    parser.add_argument("--input", required=True)
    parser.add_argument("--table", default="RECOMMENDATION_EVENTS")
    parser.add_argument("--account", required=True)
    parser.add_argument("--user", required=True)
    parser.add_argument("--password", required=True)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--role", default=None)
    args = parser.parse_args()

    load_csv_to_snowflake(
        csv_path=Path(args.input),
        table_name=args.table,
        account=args.account,
        user=args.user,
        password=args.password,
        warehouse=args.warehouse,
        database=args.database,
        schema=args.schema,
        role=args.role,
    )
    print(f"Loaded {args.input} into Snowflake table {args.table}")


if __name__ == "__main__":
    main()
