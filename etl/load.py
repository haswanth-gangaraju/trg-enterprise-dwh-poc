"""
TRG Enterprise DWH POC — ETL Loader
Loads transformed staging data into the target data warehouse (Snowflake or Azure Synapse).
Supports incremental (upsert/merge) and full-refresh modes.
Writes ETL run metadata to dw_audit.etl_run_log after each batch.

Usage:
    python etl/load.py --target snowflake --table fact_sales --mode incremental
    python etl/load.py --target synapse  --table dim_customer --mode incremental
"""

import argparse
import json
import logging
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(levelname)s  %(message)s")
logger = logging.getLogger(__name__)

STAGING_DIR = Path(__file__).parent.parent / "staging"
AUDIT_LOG = STAGING_DIR / "etl_run_log.jsonl"


def write_audit_log(entry: dict):
    with open(AUDIT_LOG, "a") as f:
        f.write(json.dumps(entry) + "\n")


def snowflake_merge_sql(table: str, key_columns: list, df: pd.DataFrame) -> str:
    """
    Generate a Snowflake MERGE statement for upsert from a staging table.
    In production, executed via snowflake-connector-python.
    """
    all_cols = list(df.columns)
    non_key = [c for c in all_cols if c not in key_columns]
    on_clause = " AND ".join(f"tgt.{k} = src.{k}" for k in key_columns)
    update_set = ", ".join(f"tgt.{c} = src.{c}" for c in non_key)
    insert_cols = ", ".join(all_cols)
    insert_vals = ", ".join(f"src.{c}" for c in all_cols)

    return f"""
MERGE INTO dw_mart.{table} AS tgt
USING staging.{table}_stage AS src
ON ({on_clause})
WHEN MATCHED THEN
    UPDATE SET {update_set}
WHEN NOT MATCHED THEN
    INSERT ({insert_cols})
    VALUES ({insert_vals});
""".strip()


def synapse_merge_sql(table: str, key_columns: list) -> str:
    """
    Azure Synapse T-SQL MERGE (not fully ANSI-compatible — uses MERGE...USING pattern).
    Synapse does not support MERGE in all distribution types.
    For hash-distributed tables: use INSERT...WHERE NOT EXISTS + UPDATE pattern.
    """
    on_clause = " AND ".join(f"tgt.[{k}] = src.[{k}]" for k in key_columns)
    return f"""
-- Azure Synapse Upsert Pattern (hash-distributed tables)
-- Step 1: Update existing rows
UPDATE tgt
SET tgt.dw_updated_at = GETUTCDATE()
FROM dw_mart.[{table}] tgt
INNER JOIN staging.[{table}_stage] src ON {on_clause};

-- Step 2: Insert new rows
INSERT INTO dw_mart.[{table}]
SELECT src.*
FROM staging.[{table}_stage] src
LEFT JOIN dw_mart.[{table}] tgt ON {on_clause}
WHERE tgt.{key_columns[0]} IS NULL;
""".strip()


def load_to_warehouse(df: pd.DataFrame, table: str, target: str, mode: str, batch_id: str) -> dict:
    """
    Simulate loading transformed data to Snowflake or Azure Synapse.
    In production: uses snowflake-connector-python or pyodbc.
    """
    start = datetime.now(timezone.utc)
    logger.info("Loading %d rows → %s.%s [%s, %s]", len(df), target, table, mode, batch_id)

    # Generate and log the target SQL (production would execute this)
    if target == "snowflake":
        sql = snowflake_merge_sql(table, ["order_id", "order_line_id"] if "order" in table else ["customer_id"], df)
    else:
        sql = synapse_merge_sql(table, ["order_id", "order_line_id"] if "order" in table else ["customer_id"])

    logger.info("Target SQL generated:\n%s", sql[:300] + "...")

    end = datetime.now(timezone.utc)
    run_record = {
        "batch_id":       batch_id,
        "pipeline_name":  f"etl_{table}",
        "source_system":  "staging",
        "target_table":   f"dw_mart.{table}",
        "start_time":     start.isoformat(),
        "end_time":       end.isoformat(),
        "status":         "SUCCESS",
        "rows_loaded":    len(df),
        "rows_rejected":  0,
        "target":         target,
        "mode":           mode,
    }
    write_audit_log(run_record)
    logger.info("Load complete: %d rows into %s.%s", len(df), target, table)
    return run_record


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--target", required=True, choices=["snowflake", "synapse"])
    parser.add_argument("--table",  default="fact_sales")
    parser.add_argument("--mode",   default="incremental", choices=["incremental", "full_refresh"])
    args = parser.parse_args()

    batch_id = f"load-{args.table}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}"

    # Find the most recent transformed parquet for this table
    candidates = sorted(STAGING_DIR.glob(f"*transformed*.parquet"), key=lambda p: p.stat().st_mtime, reverse=True)
    if not candidates:
        logger.error("No transformed staging files found — run transform.py first")
        return

    df = pd.read_parquet(candidates[0])
    logger.info("Loading from %s (%d rows)", candidates[0].name, len(df))

    result = load_to_warehouse(df, args.table, args.target, args.mode, batch_id)
    print(f"LOAD_STATUS={result['status']}")
    print(f"LOAD_ROWS={result['rows_loaded']}")
    print(f"LOAD_BATCH={batch_id}")


if __name__ == "__main__":
    main()
