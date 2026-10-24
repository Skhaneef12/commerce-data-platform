"""Catalogue of source systems (10 sources feeding the lakehouse).

  Oracle ERP (7 tables)  -> batch, incremental by UPDATED_AT (JDBC locally, ADF in Azure)
  CRM CSV export         -> file drops into landing/, ingested exactly once
  Kafka (2 topics)       -> clickstream + order status events, streaming
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class OracleTable:
    name: str
    primary_key: str
    watermark_col: str = "UPDATED_AT"
    parallel_read: bool = False  # split the JDBC read into ranges on the primary key


ORACLE_TABLES = [
    OracleTable("customers", "CUSTOMER_ID"),
    OracleTable("products", "PRODUCT_ID"),
    OracleTable("price_list", "PRICE_ID"),
    OracleTable("orders", "ORDER_ID", parallel_read=True),
    OracleTable("order_lines", "ORDER_LINE_ID", parallel_read=True),
    OracleTable("quotes", "QUOTE_ID"),
    OracleTable("subscriptions", "SUBSCRIPTION_ID"),
]

ORACLE_BY_NAME = {t.name: t for t in ORACLE_TABLES}

KAFKA_TOPICS = ("clickstream.events", "order.events")
CRM_LANDING_DIR = "crm"
