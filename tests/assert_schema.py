"""
TRG Enterprise DWH POC — Schema & Pipeline Assertion Suite
Validates DDL files, ETL scripts, and Power BI semantic model structure.
Run from the project root: python tests/assert_schema.py
"""

import os
import re
import sys

# Ensure UTF-8 output on Windows
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

PASS = 0
FAIL = 0
RESULTS = []


def check(name: str, condition: bool, detail: str = ""):
    global PASS, FAIL
    if condition:
        PASS += 1
        RESULTS.append(f"  PASS  {name}")
    else:
        FAIL += 1
        RESULTS.append(f"  FAIL  {name}" + (f" — {detail}" if detail else ""))


def read(rel_path: str) -> str:
    try:
        with open(os.path.join(BASE, rel_path), encoding="utf-8") as f:
            return f.read()
    except FileNotFoundError:
        return ""


# ─── Section 1: Project Structure ─────────────────────────────────────────────

print("Section 1: Project Structure")

required_files = [
    "README.md",
    "schema/ddl/01_dimensions.sql",
    "schema/ddl/02_facts.sql",
    "schema/ddl/03_audit_tables.sql",
    "etl/extract.py",
    "etl/transform.py",
    "etl/load.py",
    "powerbi/semantic_model.py",
    "tests/assert_schema.py",
    ".github/workflows/ci.yml",
    ".gitignore",
]

for f in required_files:
    check(f"File exists: {f}", os.path.exists(os.path.join(BASE, f)))

# ─── Section 2: Dimension DDL ─────────────────────────────────────────────────

print("\nSection 2: Dimension DDL (01_dimensions.sql)")

dim_sql = read("schema/ddl/01_dimensions.sql")

check("dim_date table defined", "dim_date" in dim_sql)
check("dim_date has full_date column", "full_date" in dim_sql)
check("dim_date has year, quarter, month_name", all(k in dim_sql for k in ["year", "quarter", "month_name"]))

check("dim_customer table defined", "dim_customer" in dim_sql)
check("dim_customer has SCD2 columns (valid_from, valid_to)", "valid_from" in dim_sql and "valid_to" in dim_sql)
check("dim_customer has is_current flag", "is_current" in dim_sql)
check("dim_customer has dw_hash column", "dw_hash" in dim_sql)
check("dim_customer has customer_sk surrogate key", "customer_sk" in dim_sql)
check("dim_customer has natural key (customer_id)", "customer_id" in dim_sql)

check("dim_product table defined", "dim_product" in dim_sql)
check("dim_product has SCD2 pattern", "product_sk" in dim_sql and "dw_hash" in dim_sql)

check("dim_channel table defined", "dim_channel" in dim_sql)
check("dim_geography table defined", "dim_geography" in dim_sql)

check("Indexes defined for dimension tables", "CREATE INDEX" in dim_sql or "CREATE NONCLUSTERED INDEX" in dim_sql or "idx_" in dim_sql.lower())

# ─── Section 3: Fact DDL ──────────────────────────────────────────────────────

print("\nSection 3: Fact DDL (02_facts.sql)")

fact_sql = read("schema/ddl/02_facts.sql")

check("fact_sales table defined", "fact_sales" in fact_sql)
check("fact_sales has order_id and order_line_id", "order_id" in fact_sql and "order_line_id" in fact_sql)
check("fact_sales has revenue columns (gross, net, margin)", all(k in fact_sql for k in ["gross_revenue", "net_revenue", "gross_margin"]))
check("fact_sales has is_return flag", "is_return" in fact_sql)
check("fact_sales has FK to dim_date (order_date_sk)", "order_date_sk" in fact_sql)
check("fact_sales has FK to dim_customer (customer_sk)", "customer_sk" in fact_sql)
check("fact_sales has FK to dim_channel (channel_sk)", "channel_sk" in fact_sql)
check("fact_sales has Snowflake CLUSTER BY annotation", "cluster_by" in fact_sql.lower() or "CLUSTER BY" in fact_sql)
check("fact_sales has Synapse HASH distribution annotation", "HASH" in fact_sql)

check("fact_customer_activity table defined", "fact_customer_activity" in fact_sql)
check("fact_retention_snapshot table defined", "fact_retention_snapshot" in fact_sql)
check("fact_retention_snapshot has retention_cohort_sk", "retention_cohort_sk" in fact_sql)
check("fact_retention_snapshot has is_active and is_churned_this_month", all(k in fact_sql for k in ["is_active", "is_churned_this_month"]))

# ─── Section 4: Audit DDL ─────────────────────────────────────────────────────

print("\nSection 4: Audit DDL (03_audit_tables.sql)")

audit_sql = read("schema/ddl/03_audit_tables.sql")

check("dw_audit.etl_run_log table defined", "etl_run_log" in audit_sql)
check("etl_run_log has batch_id column", "batch_id" in audit_sql)
check("etl_run_log has status column (RUNNING|SUCCESS|FAILED)", "status" in audit_sql)
check("etl_run_log has watermark columns", "watermark" in audit_sql)
check("etl_run_log has rows_loaded and rows_rejected", "rows_loaded" in audit_sql and "rows_rejected" in audit_sql)

check("dw_audit.dq_assertion_log table defined", "dq_assertion_log" in audit_sql)
check("dq_assertion_log has assertion_type", "assertion_type" in audit_sql)
check("dq_assertion_log has rows_checked and rows_failed", "rows_checked" in audit_sql and "rows_failed" in audit_sql)

check("dw_audit.scd_change_log table defined", "scd_change_log" in audit_sql)
check("scd_change_log has old_values and new_values", "old_values" in audit_sql and "new_values" in audit_sql)
check("scd_change_log has changed_columns (JSON)", "changed_columns" in audit_sql)

# ─── Section 5: ETL — extract.py ──────────────────────────────────────────────

print("\nSection 5: ETL — extract.py")

extract = read("etl/extract.py")

check("Watermark registry (load_watermarks / save_watermark)", "load_watermarks" in extract and "save_watermark" in extract)
check("Watermark file uses JSON", "watermarks.json" in extract)
check("extract_from_sql_server function defined", "def extract_from_sql_server" in extract)
check("extract_from_sql_server uses watermark_column parameter", "watermark_column" in extract)
check("Incremental watermark comment (pyodbc in production)", "pyodbc" in extract)
check("extract_from_rest_api function defined", "def extract_from_rest_api" in extract)
check("REST extract has pagination (page parameter)", "page" in extract)
check("save_to_staging writes parquet", "to_parquet" in extract)
check("Batch ID uses timestamp + UUID", "uuid" in extract and "strftime" in extract)
check("STAGING_DIR defined", "STAGING_DIR" in extract)

# ─── Section 6: ETL — transform.py ────────────────────────────────────────────

print("\nSection 6: ETL — transform.py")

transform = read("etl/transform.py")

check("DQ framework: assert_not_null defined", "def assert_not_null" in transform)
check("DQ framework: assert_unique defined", "def assert_unique" in transform)
check("DQ framework: assert_non_negative defined", "def assert_non_negative" in transform)
check("DQ framework: get_dq_summary defined", "def get_dq_summary" in transform)
check("DQ log captures table, assertion, status, rows_checked, rows_failed",
      all(k in transform for k in ["table", "assertion", "status", "rows_checked", "rows_failed"]))

check("SCD2: compute_dw_hash uses SHA-256", "sha256" in transform)
check("SCD2: detect_scd_changes returns new/changed/unchanged", "def detect_scd_changes" in transform and "unchanged" in transform)
check("SCD_TRACKED_COLUMNS defined", "SCD_TRACKED_COLUMNS" in transform)
check("SCD_TRACKED_COLUMNS includes customer_tier and region", "customer_tier" in transform and "region" in transform)

check("transform_sales: revenue calculations (gross, discount, net, margin)", all(k in transform for k in ["gross_revenue_gbp", "discount_amount_gbp", "net_revenue_gbp", "gross_margin_gbp"]))
check("transform_sales: date surrogate key (YYYYMMDD integer)", "order_date_sk" in transform and "strftime" in transform)
check("transform_sales: DQ checks on order_id, order_line_id, net_revenue", all(k in transform for k in ["order_id", "order_line_id", "net_revenue_gbp"]))

check("transform_customers: email SHA-256 hash (GDPR compliance)", "email_hash" in transform and "sha256" in transform)
check("transform_customers: dw_hash computation", "dw_hash" in transform)
check("transform_customers: default values (bronze tier, GB country)", "bronze" in transform and "GB" in transform)

# ─── Section 7: ETL — load.py ─────────────────────────────────────────────────

print("\nSection 7: ETL — load.py")

load = read("etl/load.py")

check("snowflake_merge_sql function defined", "def snowflake_merge_sql" in load)
check("Snowflake MERGE uses dw_mart schema", "dw_mart" in load)
check("Snowflake MERGE has WHEN MATCHED / WHEN NOT MATCHED", "WHEN MATCHED" in load and "WHEN NOT MATCHED" in load)

check("synapse_merge_sql function defined", "def synapse_merge_sql" in load)
check("Synapse uses UPDATE + INSERT pattern (not MERGE)", "UPDATE tgt" in load and "INSERT INTO" in load)
check("Synapse pattern comment (hash-distributed tables)", "hash-distributed" in load or "hash distributed" in load.lower())

check("load_to_warehouse function defined", "def load_to_warehouse" in load)
check("load_to_warehouse supports snowflake and synapse targets", "snowflake" in load and "synapse" in load)
check("load_to_warehouse writes to etl_run_log", "write_audit_log" in load)
check("Audit log includes batch_id, status, rows_loaded, rows_rejected", all(k in load for k in ["batch_id", "status", "rows_loaded", "rows_rejected"]))
check("CLI supports incremental and full_refresh modes", "incremental" in load and "full_refresh" in load)

# ─── Section 8: Power BI Semantic Model ───────────────────────────────────────

print("\nSection 8: Power BI Semantic Model (powerbi/semantic_model.py)")

pbi = read("powerbi/semantic_model.py")

check("VIEWS dict defined with 3 DirectQuery views",
      "vw_sales_summary" in pbi and "vw_retention_cohort" in pbi and "vw_product_performance" in pbi)

check("vw_sales_summary joins fact_sales → dim_date, dim_customer, dim_channel, dim_product",
      all(k in pbi for k in ["dim_date", "dim_customer", "dim_channel", "dim_product"]))
check("vw_sales_summary aggregates revenue and units",
      "gross_revenue_gbp" in pbi and "net_revenue_gbp" in pbi and "units_sold" in pbi)
check("vw_sales_summary filters is_return = FALSE", "is_return = FALSE" in pbi or "is_return=FALSE" in pbi)

check("vw_retention_cohort uses fact_retention_snapshot", "fact_retention_snapshot" in pbi)
check("vw_retention_cohort has active_customers and churned_this_month",
      "active_customers" in pbi and "churned_this_month" in pbi)

check("vw_product_performance has margin_pct calculation",
      "margin_pct" in pbi and "NULLIF" in pbi)

check("DAX_MEASURES list has 8 measures", pbi.count('"name"') >= 8)
check("DAX has Total Net Revenue measure", "Total Net Revenue" in pbi)
check("DAX has Gross Margin % measure", "Gross Margin %" in pbi)
check("DAX has Average Order Value measure", "Average Order Value" in pbi)
check("DAX has Active Customer Count (LASTDATE pattern)", "Active Customer Count" in pbi and "LASTDATE" in pbi)
check("DAX has Monthly Churn Rate measure", "Monthly Churn Rate" in pbi)
check("DAX has Margin by Category measure", "Margin by Category" in pbi)
check("DAX has Revenue MoM Growth (DATEADD pattern)", "Revenue MoM Growth" in pbi and "DATEADD" in pbi)
check("DAX has Units Sold measure", "Units Sold" in pbi)
check("DAX measures have format strings (£, %, #,0)", "£" in pbi and "0.0%" in pbi)
check("DAX measures organised into folders (Revenue, Retention, Product, Growth)",
      all(k in pbi for k in ['"Revenue"', '"Retention"', '"Product"', '"Growth"']))

check("generate_sql_views and generate_dax_registry functions defined",
      "def generate_sql_views" in pbi and "def generate_dax_registry" in pbi)
check("Output path uses OUTPUT_DIR", "OUTPUT_DIR" in pbi)
check("CLI supports --output sql, dax_registry, all", all(k in pbi for k in ['"sql"', '"dax_registry"', '"all"']))

# ─── Section 9: CI/CD ─────────────────────────────────────────────────────────

print("\nSection 9: CI/CD (.github/workflows/ci.yml)")

ci = read(".github/workflows/ci.yml")

check("CI workflow file exists", bool(ci))
check("CI triggers on pull_request to main", "pull_request" in ci and "main" in ci)
check("CI runs schema assertions (assert_schema.py)", "assert_schema.py" in ci)
check("CI installs Python dependencies", "pip install" in ci)
check("CI job for ETL validation defined", "etl" in ci.lower() or "schema" in ci.lower())

# ─── Summary ──────────────────────────────────────────────────────────────────

print("\n" + "=" * 60)
for r in RESULTS:
    print(r)
print("=" * 60)
print(f"\nTotal: {PASS + FAIL}  |  PASS: {PASS}  |  FAIL: {FAIL}")

if FAIL > 0:
    print(f"\n{FAIL} assertion(s) failed.")
    sys.exit(1)
else:
    print("\nAll assertions passed.")
    sys.exit(0)
