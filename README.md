# TRG Enterprise Data Warehouse POC

**Role:** Data Warehouse Engineer — Tenth Revolution Group (TRG)
**Rate:** £400–450/day | Outside IR35 | City of London (Hybrid)
**Tech:** Snowflake · Azure Synapse · SQL Server · Azure Data Factory · Power BI · DAX · Star Schema · SCD Type 2 · ETL/ELT · dbt

---

## Architecture

```
Source Systems                ETL Layer              Data Warehouse             Reporting
─────────────────────────────────────────────────────────────────────────────────────────
SQL Server (OLTP)     ──►  Python ETL          ──►  Snowflake / Synapse  ──►  Power BI
REST APIs             ──►  (extract.py             Star Schema                 DAX Measures
Flat Files (CSV/JSON) ──►   transform.py     ──►  ┌──────────────────────┐  ──►  Self-Serve
                             load.py)              │  Dimension Tables    │      Analytics
                                                   │  (SCD Type 2)        │
                                                   │  Fact Tables         │
                                                   │  (Hash Distributed)  │
                                                   │  Audit Tables        │
                                                   └──────────────────────┘
                                                          │
                                                   Power BI Semantic Layer
                                                   (SQL Views + DAX Measures)
```

## Key Capabilities Demonstrated

| Capability | Implementation |
|---|---|
| Star schema design | 5 dimension tables + 3 fact tables with proper surrogate keys |
| SCD Type 2 | Customer and product dimension change history tracking |
| Hash distribution | Fact tables distributed on high-cardinality transaction keys |
| ETL pipeline | Python-based extract, transform, load with incremental watermark |
| Data quality | Assertion framework on all fact/dim tables with audit logging |
| Power BI layer | SQL views + DAX measure registry for self-serve analytics |
| CI/CD | GitHub Actions: schema assertions on every PR |

## Project Structure

```
trg-enterprise-dwh-poc/
├── schema/
│   └── ddl/
│       ├── 01_dimensions.sql      # SCD Type 2 dimension DDL (Snowflake / Synapse)
│       ├── 02_facts.sql           # Fact tables with hash/replicate distribution
│       └── 03_audit_tables.sql    # ETL audit and data quality log tables
├── etl/
│   ├── extract.py                 # Multi-source extraction (SQL Server + REST API)
│   ├── transform.py               # Business rules, SCD logic, data quality checks
│   └── load.py                    # Incremental load into warehouse staging and mart
├── powerbi/
│   └── semantic_model.py          # Generates Power BI-compatible SQL views + DAX registry
├── tests/
│   └── assert_schema.py           # DDL and ETL integrity assertions (run in CI)
├── .github/
│   └── workflows/
│       └── ci.yml                 # PR-triggered schema assertion CI
└── .gitignore
```

## Quick Start

```bash
# Install dependencies
pip install pyodbc snowflake-connector-python pandas sqlalchemy requests

# Run ETL pipeline (end-to-end)
python etl/extract.py --source sql_server --watermark 2026-01-01
python etl/transform.py
python etl/load.py --target snowflake --mode incremental

# Generate Power BI semantic layer SQL views
python powerbi/semantic_model.py

# Run schema assertions
python tests/assert_schema.py
```
