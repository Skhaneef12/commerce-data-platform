# Source-to-Target Mapping (bronze -> silver)

_Generated from `src/commerce_platform/resources/mappings/*.yaml` by `python tools/render_mapping_docs.py`. Do not edit by hand._

## silver.crm_customers

Contacts from the CRM export (marketing system). Overlaps the ERP with messier data. Input to MDM.

- **Source:** `bronze.crm_customers`
- **Business key:** `crm_id`
- **Latest version wins by:** `last_modified`
- **Partitioned by:** `-`

| Target column | Type | Required | Transformation rule | Description |
|---|---|---|---|---|
| `crm_id` | string | yes | `upper(trim(crm_id))` | CRM contact id |
| `first_name` | string |  | `initcap(trim(first_name))` |  |
| `last_name` | string |  | `initcap(trim(last_name))` |  |
| `email` | string |  | `nullif(lower(trim(email)), '')` |  |
| `phone` | string |  | `direct (phone)` |  |
| `country_code` | string |  | `upper(trim(country))` |  |
| `lead_source` | string |  | `lower(lead_source)` |  |
| `last_modified` | timestamp | yes | `direct (last_modified)` |  |
| `source_file` | string |  | `direct (_source_file)` | Landing file the row came from |

## silver.customers

Customer accounts from the ERP (system of record for billing). Input to MDM.

- **Source:** `bronze.oracle_customers`
- **Business key:** `customer_id`
- **Latest version wins by:** `updated_at`
- **Partitioned by:** `-`

| Target column | Type | Required | Transformation rule | Description |
|---|---|---|---|---|
| `customer_id` | bigint | yes | `direct (CUSTOMER_ID)` | ERP customer number |
| `first_name` | string |  | `initcap(trim(FIRST_NAME))` |  |
| `last_name` | string |  | `initcap(trim(LAST_NAME))` |  |
| `email` | string |  | `lower(trim(EMAIL))` | Lower-cased and trimmed |
| `phone` | string |  | `direct (PHONE)` | As entered; normalized in MDM |
| `country_code` | string |  | `upper(COUNTRY_CODE)` |  |
| `segment` | string |  | `upper(SEGMENT)` |  |
| `created_at` | timestamp | yes | `direct (CREATED_AT)` |  |
| `updated_at` | timestamp | yes | `direct (UPDATED_AT)` |  |

## silver.order_lines

Order line items (one row per product on an order).

- **Source:** `bronze.oracle_order_lines`
- **Business key:** `order_line_id`
- **Latest version wins by:** `updated_at`
- **Partitioned by:** `-`

| Target column | Type | Required | Transformation rule | Description |
|---|---|---|---|---|
| `order_line_id` | bigint | yes | `direct (ORDER_LINE_ID)` |  |
| `order_id` | bigint | yes | `direct (ORDER_ID)` |  |
| `product_id` | bigint | yes | `direct (PRODUCT_ID)` |  |
| `quantity` | int | yes | `direct (QUANTITY)` |  |
| `unit_price` | decimal(12,2) | yes | `direct (UNIT_PRICE)` |  |
| `discount_pct` | decimal(5,2) |  | `coalesce(DISCOUNT_PCT, 0)` |  |
| `updated_at` | timestamp | yes | `direct (UPDATED_AT)` |  |

## silver.orders

Sales order headers.

- **Source:** `bronze.oracle_orders`
- **Business key:** `order_id`
- **Latest version wins by:** `updated_at`
- **Partitioned by:** `order_date`

| Target column | Type | Required | Transformation rule | Description |
|---|---|---|---|---|
| `order_id` | bigint | yes | `direct (ORDER_ID)` | ERP order number |
| `customer_id` | bigint | yes | `direct (CUSTOMER_ID)` | ERP customer number (mapped to master id in gold) |
| `order_ts` | timestamp | yes | `direct (ORDER_TS)` |  |
| `order_date` | date | yes | `to_date(ORDER_TS)` | Partition column (UTC) |
| `status` | string | yes | `upper(trim(STATUS))` |  |
| `currency` | string | yes | `upper(CURRENCY)` |  |
| `channel` | string |  | `coalesce(upper(CHANNEL), 'UNKNOWN')` |  |
| `updated_at` | timestamp | yes | `direct (UPDATED_AT)` |  |

## silver.price_list

Price list per product and currency with validity ranges.

- **Source:** `bronze.oracle_price_list`
- **Business key:** `price_id`
- **Latest version wins by:** `updated_at`
- **Partitioned by:** `-`

| Target column | Type | Required | Transformation rule | Description |
|---|---|---|---|---|
| `price_id` | bigint | yes | `direct (PRICE_ID)` |  |
| `product_id` | bigint | yes | `direct (PRODUCT_ID)` |  |
| `currency` | string | yes | `upper(CURRENCY)` |  |
| `unit_price` | decimal(12,2) | yes | `direct (UNIT_PRICE)` |  |
| `valid_from` | date | yes | `direct (VALID_FROM)` |  |
| `valid_to` | date |  | `coalesce(cast(VALID_TO as date), date'9999-12-31')` | Open-ended ranges become 9999-12-31 |
| `updated_at` | timestamp | yes | `direct (UPDATED_AT)` |  |

## silver.products

Product catalog.

- **Source:** `bronze.oracle_products`
- **Business key:** `product_id`
- **Latest version wins by:** `updated_at`
- **Partitioned by:** `-`

| Target column | Type | Required | Transformation rule | Description |
|---|---|---|---|---|
| `product_id` | bigint | yes | `direct (PRODUCT_ID)` |  |
| `sku` | string | yes | `upper(trim(SKU))` |  |
| `product_name` | string | yes | `trim(PRODUCT_NAME)` |  |
| `category` | string |  | `direct (CATEGORY)` |  |
| `list_price` | decimal(12,2) |  | `direct (LIST_PRICE)` |  |
| `is_active` | boolean |  | `IS_ACTIVE = 1` |  |
| `updated_at` | timestamp | yes | `direct (UPDATED_AT)` |  |

## silver.quotes

Sales quotes (pipeline before an order).

- **Source:** `bronze.oracle_quotes`
- **Business key:** `quote_id`
- **Latest version wins by:** `updated_at`
- **Partitioned by:** `-`

| Target column | Type | Required | Transformation rule | Description |
|---|---|---|---|---|
| `quote_id` | bigint | yes | `direct (QUOTE_ID)` |  |
| `customer_id` | bigint | yes | `direct (CUSTOMER_ID)` |  |
| `product_id` | bigint | yes | `direct (PRODUCT_ID)` |  |
| `quantity` | int | yes | `direct (QUANTITY)` |  |
| `quoted_price` | decimal(12,2) | yes | `direct (QUOTED_PRICE)` |  |
| `status` | string | yes | `upper(STATUS)` |  |
| `created_at` | timestamp | yes | `direct (CREATED_AT)` |  |
| `expires_at` | timestamp |  | `direct (EXPIRES_AT)` |  |
| `updated_at` | timestamp | yes | `direct (UPDATED_AT)` |  |

## silver.subscriptions

Recurring subscriptions with monthly recurring revenue (MRR).

- **Source:** `bronze.oracle_subscriptions`
- **Business key:** `subscription_id`
- **Latest version wins by:** `updated_at`
- **Partitioned by:** `-`

| Target column | Type | Required | Transformation rule | Description |
|---|---|---|---|---|
| `subscription_id` | bigint | yes | `direct (SUBSCRIPTION_ID)` |  |
| `customer_id` | bigint | yes | `direct (CUSTOMER_ID)` |  |
| `product_id` | bigint | yes | `direct (PRODUCT_ID)` |  |
| `plan` | string | yes | `upper(PLAN)` |  |
| `mrr` | decimal(12,2) | yes | `direct (MRR)` | Monthly recurring revenue |
| `status` | string | yes | `upper(STATUS)` |  |
| `start_date` | date | yes | `direct (START_DATE)` |  |
| `end_date` | date |  | `direct (END_DATE)` |  |
| `updated_at` | timestamp | yes | `direct (UPDATED_AT)` |  |

