"""
TRG Enterprise DWH POC — ETL Transformer
Applies business rules, data quality checks, and SCD Type 2 change detection.
Transforms staged parquet files into DWH-ready fact and dimension records.
"""

import hashlib
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(levelname)s  %(message)s")
logger = logging.getLogger(__name__)

STAGING_DIR = Path(__file__).parent.parent / "staging"
DQ_LOG = []


# ─── Data Quality Framework ───────────────────────────────────────────────────

def assert_not_null(df: pd.DataFrame, column: str, table: str) -> bool:
    null_count = df[column].isna().sum()
    status = "PASS" if null_count == 0 else "FAIL"
    DQ_LOG.append({
        "table": table, "assertion": f"NOT_NULL({column})",
        "status": status, "rows_checked": len(df), "rows_failed": int(null_count),
    })
    if null_count > 0:
        logger.warning("DQ FAIL: %s.%s has %d null values", table, column, null_count)
    return null_count == 0


def assert_unique(df: pd.DataFrame, columns: list, table: str) -> bool:
    dupes = df.duplicated(subset=columns).sum()
    status = "PASS" if dupes == 0 else "FAIL"
    DQ_LOG.append({
        "table": table, "assertion": f"UNIQUE({', '.join(columns)})",
        "status": status, "rows_checked": len(df), "rows_failed": int(dupes),
    })
    if dupes > 0:
        logger.warning("DQ FAIL: %s has %d duplicate rows on %s", table, dupes, columns)
    return dupes == 0


def assert_non_negative(df: pd.DataFrame, column: str, table: str) -> bool:
    neg_count = (df[column] < 0).sum() if column in df.columns else 0
    status = "PASS" if neg_count == 0 else "FAIL"
    DQ_LOG.append({
        "table": table, "assertion": f"NON_NEGATIVE({column})",
        "status": status, "rows_checked": len(df), "rows_failed": int(neg_count),
    })
    return neg_count == 0


def get_dq_summary() -> dict:
    total = len(DQ_LOG)
    passed = sum(1 for r in DQ_LOG if r["status"] == "PASS")
    return {"total": total, "passed": passed, "failed": total - passed, "assertions": DQ_LOG}


# ─── SCD Type 2 Logic ─────────────────────────────────────────────────────────

SCD_TRACKED_COLUMNS = ["customer_tier", "region", "is_active", "is_churned"]


def compute_dw_hash(row: pd.Series, columns: list) -> str:
    """Hash the SCD-tracked columns to detect changes."""
    values = "|".join(str(row.get(c, "")) for c in columns)
    return hashlib.sha256(values.encode()).hexdigest()


def detect_scd_changes(current_df: pd.DataFrame, incoming_df: pd.DataFrame,
                       natural_key: str) -> dict:
    """
    Compare incoming customer data against current dimension snapshot.
    Returns dict with: new_records, changed_records, unchanged_records.
    """
    if current_df.empty:
        return {"new": incoming_df, "changed": pd.DataFrame(), "unchanged": pd.DataFrame()}

    merged = incoming_df.merge(
        current_df[[natural_key, "dw_hash", "customer_sk"]],
        on=natural_key, how="left", suffixes=("_new", "_current")
    )

    incoming_df = incoming_df.copy()
    incoming_df["_new_hash"] = incoming_df.apply(
        lambda r: compute_dw_hash(r, SCD_TRACKED_COLUMNS), axis=1
    )

    new_records = merged[merged["customer_sk"].isna()].drop(columns=["dw_hash", "customer_sk"], errors="ignore")
    changed = merged[(merged["customer_sk"].notna()) & (merged["_new_hash"] != merged["dw_hash"])]
    unchanged = merged[(merged["customer_sk"].notna()) & (merged["_new_hash"] == merged["dw_hash"])]

    logger.info("SCD analysis: %d new | %d changed | %d unchanged",
                len(new_records), len(changed), len(unchanged))
    return {"new": new_records, "changed": changed, "unchanged": unchanged}


# ─── Business Rule Transforms ─────────────────────────────────────────────────

def transform_sales(df: pd.DataFrame) -> pd.DataFrame:
    """Apply business rules to sales extract: revenue calcs, date surrogate keys."""
    df = df.copy()

    # Revenue calculations
    df["gross_revenue_gbp"] = (df["unit_price"] * df["quantity"]).round(2)
    df["discount_amount_gbp"] = (df["gross_revenue_gbp"] * df["discount_pct"] / 100).round(2)
    df["net_revenue_gbp"] = (df["gross_revenue_gbp"] - df["discount_amount_gbp"]).round(2)
    df["gross_margin_gbp"] = (df["net_revenue_gbp"] - df["unit_cost"] * df["quantity"]).round(2)

    # Date surrogate key (YYYYMMDD integer)
    df["order_date"] = pd.to_datetime(df["order_date"])
    df["order_date_sk"] = df["order_date"].dt.strftime("%Y%m%d").astype(int)

    # Standardise channel and country codes
    df["channel_code"] = df["channel_code"].str.lower().str.strip()
    df["country_code"]  = df["country_code"].str.upper().str.strip()

    # DQ checks
    assert_not_null(df, "order_id", "fact_sales_staging")
    assert_not_null(df, "customer_id", "fact_sales_staging")
    assert_unique(df, ["order_id", "order_line_id"], "fact_sales_staging")
    assert_non_negative(df, "net_revenue_gbp", "fact_sales_staging")

    logger.info("Transformed %d sales rows — DQ: %s", len(df), get_dq_summary())
    return df


def transform_customers(df: pd.DataFrame) -> pd.DataFrame:
    """Normalise customer records, compute SCD hash."""
    df = df.copy()

    # Standardise
    df["customer_tier"] = df.get("customer_tier", "bronze").fillna("bronze").str.lower().str.strip()
    df["country_code"]  = df.get("country_code", "GB").fillna("GB").str.upper().str.strip()
    df["is_active"]     = df.get("is_active", True).fillna(True)
    df["is_churned"]    = df.get("is_churned", False).fillna(False)

    # Email hash (GDPR compliance)
    if "email" in df.columns:
        df["email_hash"] = df["email"].apply(
            lambda e: hashlib.sha256(str(e).lower().strip().encode()).hexdigest()
            if pd.notna(e) else None
        )

    # SCD change detection hash
    df["dw_hash"] = df.apply(lambda r: compute_dw_hash(r, SCD_TRACKED_COLUMNS), axis=1)

    assert_not_null(df, "customer_id", "dim_customer_staging")
    assert_unique(df, ["customer_id"], "dim_customer_staging")

    return df


# ─── Main ─────────────────────────────────────────────────────────────────────

def main():
    import glob

    parquet_files = list(STAGING_DIR.glob("*.parquet"))
    if not parquet_files:
        logger.info("No staged files found in %s — run extract.py first", STAGING_DIR)
        return

    for path in parquet_files:
        df = pd.read_parquet(path)
        name = path.stem.split("-")[0]  # e.g. "orders" from "orders-20260320T..."

        if "order_id" in df.columns:
            result = transform_sales(df)
            out = STAGING_DIR / path.name.replace(".parquet", "_transformed.parquet")
            result.to_parquet(out, index=False)
            logger.info("Transformed sales → %s (%d rows)", out.name, len(result))

        elif "customer_id" in df.columns and "customer_tier" in df.columns:
            result = transform_customers(df)
            out = STAGING_DIR / path.name.replace(".parquet", "_transformed.parquet")
            result.to_parquet(out, index=False)
            logger.info("Transformed customers → %s (%d rows)", out.name, len(result))

    summary = get_dq_summary()
    print(f"DQ_TOTAL={summary['total']}")
    print(f"DQ_PASSED={summary['passed']}")
    print(f"DQ_FAILED={summary['failed']}")


if __name__ == "__main__":
    main()
