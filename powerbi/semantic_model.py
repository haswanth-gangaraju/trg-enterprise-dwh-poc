"""
TRG Enterprise DWH POC — Power BI Semantic Model Generator
Generates SQL views and a DAX measure registry for the Power BI semantic layer.
In production: views are deployed to Snowflake/Synapse for DirectQuery connections.
DAX measures are registered in Power BI Desktop via Tabular Model scripting (TMSL).

Usage:
    python powerbi/semantic_model.py --output sql
    python powerbi/semantic_model.py --output dax_registry
"""

import argparse
import json
from pathlib import Path

OUTPUT_DIR = Path(__file__).parent / "output"
OUTPUT_DIR.mkdir(exist_ok=True)

# ─── SQL Views (Power BI DirectQuery layer) ────────────────────────────────────

VIEWS = {
    "vw_sales_summary": """
-- Power BI DirectQuery view: Sales Summary
-- Used by revenue, channel, and daily trend reports
CREATE OR REPLACE VIEW powerbi.vw_sales_summary AS
SELECT
    d.full_date                     AS order_date,
    d.month_name                    AS order_month,
    d.quarter                       AS order_quarter,
    d.year                          AS order_year,
    c.customer_tier,
    c.region                        AS customer_region,
    c.country_code,
    ch.channel_name,
    ch.channel_group,
    p.category                      AS product_category,
    p.brand,
    SUM(f.gross_revenue_gbp)        AS gross_revenue_gbp,
    SUM(f.net_revenue_gbp)          AS net_revenue_gbp,
    SUM(f.gross_margin_gbp)         AS gross_margin_gbp,
    SUM(f.quantity)                 AS units_sold,
    COUNT(DISTINCT f.order_id)      AS order_count,
    COUNT(DISTINCT f.customer_sk)   AS unique_customers
FROM dw_mart.fact_sales f
JOIN dw_mart.dim_date     d  ON f.order_date_sk = d.date_sk
JOIN dw_mart.dim_customer c  ON f.customer_sk = c.customer_sk AND c.is_current = TRUE
JOIN dw_mart.dim_channel  ch ON f.channel_sk = ch.channel_sk
JOIN dw_mart.dim_product  p  ON f.product_sk = p.product_sk AND p.is_current = TRUE
WHERE f.is_return = FALSE
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11;
""",

    "vw_retention_cohort": """
-- Power BI DirectQuery view: Customer Retention Cohort
-- Used by monthly retention and LTV reports
CREATE OR REPLACE VIEW powerbi.vw_retention_cohort AS
SELECT
    cohort.full_date                AS cohort_month,
    snap.snapshot_month_sk,
    snap_d.full_date                AS snapshot_month,
    c.customer_tier,
    c.region,
    COUNT(DISTINCT snap.customer_sk)    AS customers_in_cohort,
    SUM(CASE WHEN snap.is_active THEN 1 ELSE 0 END)   AS active_customers,
    SUM(CASE WHEN snap.is_churned_this_month THEN 1 ELSE 0 END) AS churned_this_month,
    SUM(snap.revenue_ytd_gbp)           AS revenue_ytd_gbp
FROM dw_mart.fact_retention_snapshot snap
JOIN dw_mart.dim_customer c          ON snap.customer_sk = c.customer_sk AND c.is_current = TRUE
JOIN dw_mart.dim_date     snap_d     ON snap.snapshot_month_sk = snap_d.date_sk
JOIN dw_mart.dim_date     cohort     ON snap.retention_cohort_sk = cohort.date_sk
GROUP BY 1, 2, 3, 4, 5;
""",

    "vw_product_performance": """
-- Power BI DirectQuery view: Product Performance
-- Used by margin, category trend, and inventory reports
CREATE OR REPLACE VIEW powerbi.vw_product_performance AS
SELECT
    d.year,
    d.quarter,
    d.month_name,
    p.category,
    p.subcategory,
    p.brand,
    p.price_band,
    SUM(f.net_revenue_gbp)              AS net_revenue_gbp,
    SUM(f.gross_margin_gbp)             AS gross_margin_gbp,
    SUM(f.quantity)                     AS units_sold,
    COUNT(DISTINCT f.order_id)          AS order_count,
    SUM(f.gross_margin_gbp) / NULLIF(SUM(f.net_revenue_gbp), 0) AS margin_pct
FROM dw_mart.fact_sales f
JOIN dw_mart.dim_product p ON f.product_sk = p.product_sk AND p.is_current = TRUE
JOIN dw_mart.dim_date    d ON f.order_date_sk = d.date_sk
WHERE f.is_return = FALSE
GROUP BY 1, 2, 3, 4, 5, 6, 7;
""",
}

# ─── DAX Measure Registry ─────────────────────────────────────────────────────

DAX_MEASURES = [
    {
        "name":    "Total Net Revenue",
        "table":   "vw_sales_summary",
        "dax":     "SUMX(vw_sales_summary, vw_sales_summary[net_revenue_gbp])",
        "format":  "£#,0.00",
        "folder":  "Revenue",
        "description": "Total net revenue after discounts, excluding returns.",
    },
    {
        "name":    "Gross Margin %",
        "table":   "vw_sales_summary",
        "dax":     "DIVIDE(SUM(vw_sales_summary[gross_margin_gbp]), SUM(vw_sales_summary[gross_revenue_gbp]), 0)",
        "format":  "0.0%",
        "folder":  "Revenue",
        "description": "Gross margin as a percentage of gross revenue.",
    },
    {
        "name":    "Average Order Value",
        "table":   "vw_sales_summary",
        "dax":     "DIVIDE([Total Net Revenue], SUM(vw_sales_summary[order_count]), 0)",
        "format":  "£#,0.00",
        "folder":  "Revenue",
        "description": "Net revenue per order (AOV).",
    },
    {
        "name":    "Active Customer Count",
        "table":   "vw_retention_cohort",
        "dax":     "CALCULATE(SUM(vw_retention_cohort[active_customers]), LASTDATE(vw_retention_cohort[snapshot_month]))",
        "format":  "#,0",
        "folder":  "Retention",
        "description": "Number of active customers in the most recent snapshot month.",
    },
    {
        "name":    "Monthly Churn Rate",
        "table":   "vw_retention_cohort",
        "dax":     "DIVIDE(SUM(vw_retention_cohort[churned_this_month]), SUM(vw_retention_cohort[customers_in_cohort]), 0)",
        "format":  "0.0%",
        "folder":  "Retention",
        "description": "Percentage of customers who churned in the selected month.",
    },
    {
        "name":    "Margin by Category",
        "table":   "vw_product_performance",
        "dax":     "DIVIDE(SUM(vw_product_performance[gross_margin_gbp]), SUM(vw_product_performance[net_revenue_gbp]), 0)",
        "format":  "0.0%",
        "folder":  "Product",
        "description": "Gross margin % broken down by product category.",
    },
    {
        "name":    "Revenue MoM Growth",
        "table":   "vw_sales_summary",
        "dax":     "VAR cur = [Total Net Revenue] VAR prev = CALCULATE([Total Net Revenue], DATEADD(vw_sales_summary[order_date], -1, MONTH)) RETURN DIVIDE(cur - prev, prev, 0)",
        "format":  "+0.0%;-0.0%",
        "folder":  "Growth",
        "description": "Month-over-month revenue growth rate.",
    },
    {
        "name":    "Units Sold",
        "table":   "vw_sales_summary",
        "dax":     "SUM(vw_sales_summary[units_sold])",
        "format":  "#,0",
        "folder":  "Revenue",
        "description": "Total units sold (net of returns).",
    },
]


# ─── Generator ────────────────────────────────────────────────────────────────

def generate_sql_views(output_path: Path):
    combined = "\n".join(VIEWS.values())
    output_path.write_text(combined, encoding="utf-8")
    print(f"SQL views written: {output_path} ({len(VIEWS)} views)")


def generate_dax_registry(output_path: Path):
    registry = {
        "version": "1.0",
        "generated_at": "2026-03-20T00:00:00Z",
        "measures": DAX_MEASURES,
    }
    output_path.write_text(json.dumps(registry, indent=2), encoding="utf-8")
    print(f"DAX registry written: {output_path} ({len(DAX_MEASURES)} measures)")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", choices=["sql", "dax_registry", "all"], default="all")
    args = parser.parse_args()

    if args.output in ("sql", "all"):
        generate_sql_views(OUTPUT_DIR / "powerbi_views.sql")
    if args.output in ("dax_registry", "all"):
        generate_dax_registry(OUTPUT_DIR / "dax_measures.json")


if __name__ == "__main__":
    main()
