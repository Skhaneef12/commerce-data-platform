# Data Model (gold)

Kimball star schema. Grain of the main fact: **one order line**.

```mermaid
erDiagram
    DIM_CUSTOMER ||--o{ FACT_ORDER_LINES : "customer_sk (version at order time)"
    DIM_PRODUCT  ||--o{ FACT_ORDER_LINES : product_sk
    DIM_DATE     ||--o{ FACT_ORDER_LINES : date_key

    DIM_CUSTOMER {
        bigint customer_sk PK "xxhash64(master_customer_id, valid_from)"
        string master_customer_id "MDM id (MC-E<erp> / MC-C<crm>)"
        string first_name
        string last_name
        string email
        string phone
        string country_code
        string segment
        string row_hash "sha256 of tracked attributes"
        timestamp valid_from
        timestamp valid_to "null = current"
        boolean is_current
    }
    DIM_PRODUCT {
        bigint product_sk PK
        string sku
        string product_name
        string category
        decimal list_price
    }
    DIM_DATE {
        int date_key PK "yyyymmdd"
        date date
        int year
        int quarter
        int month
        boolean is_weekend
    }
    FACT_ORDER_LINES {
        bigint order_line_id PK
        bigint order_id "degenerate dimension"
        date order_date "partition"
        int date_key FK
        bigint customer_sk FK
        string master_customer_id
        bigint product_sk FK
        int quantity
        decimal gross_amount
        decimal discount_amount
        decimal net_amount
        decimal net_amount_usd
        string currency
        string channel
        string order_status "stream status if newer"
        boolean is_cancelled
    }
```

## Slowly Changing Dimensions

| Table | Type | Why |
|---|---|---|
| `dim_customer` | **SCD2** | Segment and contact changes matter historically: revenue by segment *at the time of the order* |
| `dim_product` | SCD1 | Only the current catalog attributes are needed |

**SCD2 mechanics** (`io/delta.py::scd2_merge`): one atomic `MERGE`. Changed keys appear twice in the
source: once with their key (closes the current row: `valid_to`, `is_current=false`) and once with a
NULL merge key (never matches, so the new version is inserted). Unchanged rows (same `row_hash`) are
untouched, so a re-run is a no-op.

**First version is back-dated** to 1900-01-01, so orders placed before the record was last modified
still find a customer version. Later versions start at the golden record's `updated_at`.

**Point-in-time join** in the fact: `order_ts >= valid_from AND (valid_to IS NULL OR order_ts < valid_to)`.

## Aggregates and serving

| Table | Grain | Used by |
|---|---|---|
| `agg_daily_revenue` | date x category x channel | BI dashboards (pre-aggregated, cheap to query) |
| `customer_360` | master customer | MongoDB → customer-facing apps / APIs |

## Silver keys

| Table | Business key | Newest version by |
|---|---|---|
| orders | order_id | updated_at |
| order_lines | order_line_id | updated_at |
| customers | customer_id | updated_at |
| crm_customers | crm_id | last_modified |
| products / price_list / quotes / subscriptions | *_id | updated_at |
| order_status (stream) | order_id | status_ts |
| customer_master | master_customer_id | full recompute |

Column-level mapping and transformation rules: [source-to-target-mapping.md](source-to-target-mapping.md).
