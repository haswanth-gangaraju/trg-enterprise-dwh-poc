-- ============================================================================
-- TRG Enterprise DWH POC
-- DDL: Dimension Tables (Snowflake / Azure Synapse compatible)
-- Schema: dw_mart
-- SCD Type 2 on Customer and Product dimensions
-- ============================================================================

-- Date Dimension (static, no SCD needed)
CREATE TABLE IF NOT EXISTS dw_mart.dim_date (
    date_sk           INT           NOT NULL,    -- surrogate key YYYYMMDD
    full_date         DATE          NOT NULL,
    day_of_week       TINYINT,
    day_name          VARCHAR(10),
    week_number       TINYINT,
    month_number      TINYINT,
    month_name        VARCHAR(10),
    quarter           TINYINT,
    year              SMALLINT,
    is_weekend        BOOLEAN,
    is_holiday        BOOLEAN,
    fiscal_period     VARCHAR(7),               -- e.g. 2026-P03
    CONSTRAINT pk_dim_date PRIMARY KEY (date_sk)
);

-- Customer Dimension (SCD Type 2 — tracks tier, region, and status changes)
CREATE TABLE IF NOT EXISTS dw_mart.dim_customer (
    customer_sk         BIGINT        NOT NULL,   -- surrogate key (auto-increment)
    customer_id         VARCHAR(50)   NOT NULL,   -- natural key from source
    first_name          VARCHAR(100),
    last_name           VARCHAR(100),
    email_hash          VARCHAR(64),              -- SHA-256 for GDPR compliance
    customer_tier       VARCHAR(20),             -- bronze | silver | gold | platinum
    region              VARCHAR(50),
    country_code        CHAR(2),
    registration_date   DATE,
    is_active           BOOLEAN,
    is_churned          BOOLEAN,
    -- SCD Type 2 change tracking columns
    valid_from          TIMESTAMP     NOT NULL,
    valid_to            TIMESTAMP,               -- NULL = current record
    is_current          BOOLEAN       NOT NULL DEFAULT TRUE,
    dw_hash             VARCHAR(64),             -- hash of SCD tracked columns to detect changes
    dw_created_at       TIMESTAMP     DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_dim_customer PRIMARY KEY (customer_sk)
);

-- Index: fast lookup by natural key + current flag
CREATE INDEX IF NOT EXISTS idx_dim_customer_nk ON dw_mart.dim_customer (customer_id, is_current);

-- Product Dimension (SCD Type 2 — tracks category, price band, and active status)
CREATE TABLE IF NOT EXISTS dw_mart.dim_product (
    product_sk          BIGINT        NOT NULL,
    product_id          VARCHAR(50)   NOT NULL,
    product_name        VARCHAR(200),
    category            VARCHAR(100),
    subcategory         VARCHAR(100),
    brand               VARCHAR(100),
    unit_cost_gbp       DECIMAL(10,2),
    unit_price_gbp      DECIMAL(10,2),
    price_band          VARCHAR(20),             -- budget | mid | premium | luxury
    is_active           BOOLEAN,
    -- SCD Type 2 columns
    valid_from          TIMESTAMP     NOT NULL,
    valid_to            TIMESTAMP,
    is_current          BOOLEAN       NOT NULL DEFAULT TRUE,
    dw_hash             VARCHAR(64),
    dw_created_at       TIMESTAMP     DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_dim_product PRIMARY KEY (product_sk)
);

CREATE INDEX IF NOT EXISTS idx_dim_product_nk ON dw_mart.dim_product (product_id, is_current);

-- Channel Dimension (SCD Type 1 — attributes rarely change)
CREATE TABLE IF NOT EXISTS dw_mart.dim_channel (
    channel_sk          INT           NOT NULL,
    channel_code        VARCHAR(20)   NOT NULL,
    channel_name        VARCHAR(100),
    channel_group       VARCHAR(50),             -- digital | retail | wholesale | direct
    is_digital          BOOLEAN,
    CONSTRAINT pk_dim_channel PRIMARY KEY (channel_sk)
);

-- Geography Dimension (SCD Type 1)
CREATE TABLE IF NOT EXISTS dw_mart.dim_geography (
    geography_sk        INT           NOT NULL,
    country_code        CHAR(2)       NOT NULL,
    country_name        VARCHAR(100),
    region              VARCHAR(50),
    sub_region          VARCHAR(50),
    CONSTRAINT pk_dim_geography PRIMARY KEY (geography_sk)
);
