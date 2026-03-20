-- ============================================================================
-- TRG Enterprise DWH POC
-- DDL: Fact Tables
-- Schema: dw_mart
-- Distribution: HASH on high-cardinality keys (Synapse) / Cluster keys (Snowflake)
-- ============================================================================

-- Sales Fact Table (grain: one row per order line item)
-- Azure Synapse: HASH distributed on order_id (high cardinality, even distribution)
-- Snowflake: cluster_by = ['order_date_sk', 'channel_sk']
CREATE TABLE IF NOT EXISTS dw_mart.fact_sales (
    sales_sk            BIGINT        NOT NULL,   -- surrogate key
    order_id            VARCHAR(50)   NOT NULL,   -- natural key from source
    order_line_id       VARCHAR(50)   NOT NULL,
    order_date_sk       INT           NOT NULL,   -- FK → dim_date
    ship_date_sk        INT,                      -- FK → dim_date (nullable: not yet shipped)
    customer_sk         BIGINT        NOT NULL,   -- FK → dim_customer (current version)
    product_sk          BIGINT        NOT NULL,   -- FK → dim_product (version at order date)
    channel_sk          INT           NOT NULL,   -- FK → dim_channel
    geography_sk        INT,                      -- FK → dim_geography
    quantity            INT,
    unit_price_gbp      DECIMAL(10,2),
    unit_cost_gbp       DECIMAL(10,2),
    discount_pct        DECIMAL(5,2),
    gross_revenue_gbp   DECIMAL(12,2),
    net_revenue_gbp     DECIMAL(12,2),
    gross_margin_gbp    DECIMAL(12,2),
    is_return           BOOLEAN       DEFAULT FALSE,
    -- ETL lineage
    source_system       VARCHAR(50),
    etl_batch_id        VARCHAR(50),
    dw_created_at       TIMESTAMP     DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_fact_sales PRIMARY KEY (sales_sk)
    -- Note: FK constraints commented out for DWH performance; enforced via ETL assertions
    -- CONSTRAINT fk_fact_sales_date    FOREIGN KEY (order_date_sk) REFERENCES dw_mart.dim_date(date_sk)
    -- CONSTRAINT fk_fact_sales_customer FOREIGN KEY (customer_sk) REFERENCES dw_mart.dim_customer(customer_sk)
)
-- Snowflake: uncomment cluster key; Synapse: use DISTRIBUTION = HASH(order_id)
-- CLUSTER BY (order_date_sk, channel_sk)   -- Snowflake
-- DISTRIBUTION = HASH(order_id)            -- Azure Synapse
;

CREATE INDEX IF NOT EXISTS idx_fact_sales_date ON dw_mart.fact_sales (order_date_sk);
CREATE INDEX IF NOT EXISTS idx_fact_sales_customer ON dw_mart.fact_sales (customer_sk);
CREATE INDEX IF NOT EXISTS idx_fact_sales_product ON dw_mart.fact_sales (product_sk);

-- Customer Activity Fact Table (grain: one row per customer per day active)
CREATE TABLE IF NOT EXISTS dw_mart.fact_customer_activity (
    activity_sk         BIGINT        NOT NULL,
    activity_date_sk    INT           NOT NULL,
    customer_sk         BIGINT        NOT NULL,
    channel_sk          INT,
    session_count       INT,
    page_views          INT,
    orders_placed       INT,
    revenue_gbp         DECIMAL(12,2),
    is_first_purchase   BOOLEAN,
    etl_batch_id        VARCHAR(50),
    dw_created_at       TIMESTAMP     DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_fact_activity PRIMARY KEY (activity_sk)
);

-- Monthly Retention Snapshot Fact (grain: one row per customer per month)
CREATE TABLE IF NOT EXISTS dw_mart.fact_retention_snapshot (
    snapshot_sk         BIGINT        NOT NULL,
    snapshot_month_sk   INT           NOT NULL,
    customer_sk         BIGINT        NOT NULL,
    is_active           BOOLEAN,
    is_churned_this_month BOOLEAN,
    is_reactivated      BOOLEAN,
    orders_ytd          INT,
    revenue_ytd_gbp     DECIMAL(12,2),
    months_since_last_order INT,
    retention_cohort_sk INT,                     -- FK → first-purchase month dim_date
    etl_batch_id        VARCHAR(50),
    dw_created_at       TIMESTAMP     DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_fact_retention PRIMARY KEY (snapshot_sk)
);
