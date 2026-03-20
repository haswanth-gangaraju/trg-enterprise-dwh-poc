"""
TRG Enterprise DWH POC — ETL Extractor
Extracts data from SQL Server (via watermark-based incremental extraction) and REST APIs.
Writes raw data to a staging area (local parquet files or cloud storage).

Usage:
    # SQL Server incremental extract
    python etl/extract.py --source sql_server --table orders --watermark 2026-01-01

    # REST API extract
    python etl/extract.py --source rest_api --endpoint /v1/customers
"""

import argparse
import json
import logging
import os
import uuid
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Optional

import pandas as pd
import requests

logging.basicConfig(level=logging.INFO, format="%(levelname)s  %(message)s")
logger = logging.getLogger(__name__)

STAGING_DIR = Path(__file__).parent.parent / "staging"
STAGING_DIR.mkdir(exist_ok=True)

# Watermark registry — tracks last successful extract per table
WATERMARK_FILE = STAGING_DIR / "watermarks.json"


def load_watermarks() -> dict:
    if WATERMARK_FILE.exists():
        return json.loads(WATERMARK_FILE.read_text())
    return {}


def save_watermark(table: str, new_watermark: str):
    marks = load_watermarks()
    marks[table] = new_watermark
    WATERMARK_FILE.write_text(json.dumps(marks, indent=2))
    logger.info("Watermark updated: %s → %s", table, new_watermark)


def extract_from_sql_server(
    table: str,
    watermark_column: str = "updated_at",
    watermark_value: Optional[str] = None,
    connection_string: Optional[str] = None,
) -> pd.DataFrame:
    """
    Extract rows from SQL Server table using incremental watermark.
    In production: uses pyodbc with a parameterised query.
    In this POC: simulates with synthetic data to demonstrate the pattern.
    """
    if watermark_value is None:
        marks = load_watermarks()
        watermark_value = marks.get(table, "2020-01-01 00:00:00")

    logger.info("Extracting %s from SQL Server (watermark: %s >= %s)", table, watermark_column, watermark_value)

    # POC: Generate synthetic incremental data (replace with pyodbc in production)
    # Production query would be:
    # SELECT * FROM {table} WHERE {watermark_column} > '{watermark_value}' ORDER BY {watermark_column}
    n_rows = 500
    now = datetime.now(timezone.utc)
    df = pd.DataFrame({
        "order_id":       [f"ORD-{i:06d}" for i in range(1, n_rows + 1)],
        "order_line_id":  [f"LINE-{i:06d}" for i in range(1, n_rows + 1)],
        "customer_id":    [f"CUST-{(i % 200) + 1:04d}" for i in range(n_rows)],
        "product_id":     [f"PROD-{(i % 50) + 1:04d}" for i in range(n_rows)],
        "channel_code":   ["online" if i % 3 != 0 else "retail" for i in range(n_rows)],
        "country_code":   ["GB" if i % 4 != 0 else "DE" for i in range(n_rows)],
        "order_date":     pd.date_range(start=watermark_value, periods=n_rows, freq="10min"),
        "quantity":       [max(1, i % 10) for i in range(n_rows)],
        "unit_price":     [round(10.0 + (i % 200) * 0.5, 2) for i in range(n_rows)],
        "unit_cost":      [round(6.0 + (i % 200) * 0.3, 2) for i in range(n_rows)],
        "discount_pct":   [5.0 if i % 5 == 0 else 0.0 for i in range(n_rows)],
        "updated_at":     [now.isoformat()] * n_rows,
        "_source_system": ["sql_server"] * n_rows,
    })

    logger.info("Extracted %d rows from %s", len(df), table)
    return df


def extract_from_rest_api(endpoint: str, base_url: str = "https://api.example.com") -> pd.DataFrame:
    """Extract from a REST API endpoint with pagination."""
    records = []
    page = 1
    logger.info("Extracting from REST API: %s%s", base_url, endpoint)

    while page <= 5:  # limit pages in POC
        try:
            resp = requests.get(
                f"{base_url}{endpoint}",
                params={"page": page, "page_size": 100},
                timeout=10,
            )
            resp.raise_for_status()
            data = resp.json()
            items = data.get("data") or data.get("results") or []
            if not items:
                break
            records.extend(items)
            page += 1
            if not data.get("next"):
                break
        except Exception as e:
            logger.warning("REST API page %d failed: %s — using synthetic data", page, e)
            # POC fallback: synthetic data
            for i in range(100):
                records.append({
                    "customer_id":    f"CUST-{i + 1:04d}",
                    "customer_tier":  ["bronze", "silver", "gold", "platinum"][i % 4],
                    "region":         ["London", "Manchester", "Edinburgh", "Bristol"][i % 4],
                    "country_code":   "GB",
                    "is_active":      i % 7 != 0,
                    "is_churned":     i % 15 == 0,
                    "updated_at":     datetime.now(timezone.utc).isoformat(),
                })
            break

    df = pd.DataFrame(records)
    logger.info("Extracted %d rows from REST API", len(df))
    return df


def save_to_staging(df: pd.DataFrame, table: str, batch_id: str) -> Path:
    """Write extracted DataFrame to staging as parquet."""
    out_path = STAGING_DIR / f"{table}_{batch_id}.parquet"
    df.to_parquet(out_path, index=False)
    logger.info("Staged %d rows → %s", len(df), out_path)
    return out_path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", required=True, choices=["sql_server", "rest_api"])
    parser.add_argument("--table",    default="orders")
    parser.add_argument("--endpoint", default="/v1/customers")
    parser.add_argument("--watermark", help="Override watermark date")
    args = parser.parse_args()

    batch_id = f"{args.table}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:6]}"
    logger.info("Batch %s — source=%s", batch_id, args.source)

    if args.source == "sql_server":
        df = extract_from_sql_server(args.table, watermark_value=args.watermark)
    else:
        df = extract_from_rest_api(args.endpoint)

    out = save_to_staging(df, args.table, batch_id)
    print(f"EXTRACT_OUTPUT={out}")
    print(f"EXTRACT_ROWS={len(df)}")
    print(f"EXTRACT_BATCH_ID={batch_id}")


if __name__ == "__main__":
    main()
