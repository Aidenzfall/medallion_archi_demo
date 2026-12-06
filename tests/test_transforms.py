"""Unit tests for Medallion Bronze, Silver, and Gold transformations."""

from __future__ import annotations

import pytest

from medallion_demo.config import get_env_config
from medallion_demo.transforms import (
    aggregate_gold_daily_revenue,
    clean_silver_orders,
    ingest_bronze_rows,
)


def test_get_env_config_defaults_and_validation() -> None:
    dev = get_env_config("dev")
    assert dev.bronze_table == "dev_catalog.medallion_demo.orders_bronze"
    assert dev.silver_table == "dev_catalog.medallion_demo.orders_silver"
    assert dev.gold_table == "dev_catalog.medallion_demo.gold_daily_revenue"

    prod = get_env_config("PROD", catalog="enterprise_prod", schema="sales")
    assert prod.env == "prod"
    assert prod.gold_table == "enterprise_prod.sales.gold_daily_revenue"

    with pytest.raises(ValueError, match="Unsupported env"):
        get_env_config("qa")


def test_ingest_bronze_rows_stamps_lineage_metadata() -> None:
    raw = [{"order_id": "ORD-1", "amount": "10.00"}]
    bronze = ingest_bronze_rows(raw, source_file="orders.csv", ingested_at="2026-01-05T00:00:00Z")

    assert len(bronze) == 1
    assert bronze[0]["_source_file"] == "orders.csv"
    assert bronze[0]["_ingested_at"] == "2026-01-05T00:00:00Z"
    assert bronze[0]["_layer"] == "bronze"
    assert bronze[0]["amount"] == "10.00"


def test_clean_silver_orders_normalizes_deduplicates_and_quarantines() -> None:
    bronze_rows = [
        {
            "order_id": "ORD-2",
            "customer_id": "C-2",
            "order_date": "2026-01-05",
            "updated_at": "2026-01-05T10:00:00Z",
            "country": " us ",
            "status": "COMPLETED",
            "amount": "89.99",
        },
        {
            "order_id": "ORD-2",
            "customer_id": "C-2",
            "order_date": "2026-01-05",
            "updated_at": "2026-01-05T12:00:00Z",
            "country": "US",
            "status": "completed",
            "amount": "99.99",
        },
        {
            "order_id": "ORD-BAD-CUST",
            "customer_id": "",
            "order_date": "2026-01-05",
            "updated_at": "2026-01-05T12:00:00Z",
            "country": "in",
            "status": "completed",
            "amount": "20.00",
        },
        {
            "order_id": "ORD-NEG",
            "customer_id": "C-3",
            "order_date": "2026-01-05",
            "updated_at": "2026-01-05T12:00:00Z",
            "country": "in",
            "status": "completed",
            "amount": "-5.00",
        },
        {
            "order_id": "ORD-NAN",
            "customer_id": "C-4",
            "order_date": "2026-01-05",
            "updated_at": "2026-01-05T12:00:00Z",
            "country": "in",
            "status": "completed",
            "amount": "abc",
        },
    ]

    silver, quarantine = clean_silver_orders(bronze_rows)

    assert len(silver) == 1
    assert silver[0]["order_id"] == "ORD-2"
    assert silver[0]["country"] == "US"
    assert silver[0]["status"] == "completed"
    assert silver[0]["amount"] == 99.99

    reasons = {row["order_id"]: row["_quarantine_reason"] for row in quarantine}
    assert reasons == {
        "ORD-BAD-CUST": "missing_customer_id",
        "ORD-NEG": "non_positive_amount",
        "ORD-NAN": "invalid_amount",
    }


def test_aggregate_gold_daily_revenue_filters_completed_orders() -> None:
    silver_rows = [
        {
            "order_id": "O1",
            "customer_id": "C1",
            "order_date": "2026-01-05",
            "country": "IN",
            "status": "completed",
            "amount": 100.0,
        },
        {
            "order_id": "O2",
            "customer_id": "C1",
            "order_date": "2026-01-05",
            "country": "IN",
            "status": "completed",
            "amount": 50.0,
        },
        {
            "order_id": "O3",
            "customer_id": "C2",
            "order_date": "2026-01-05",
            "country": "IN",
            "status": "cancelled",
            "amount": 500.0,
        },
    ]

    gold = aggregate_gold_daily_revenue(silver_rows)
    assert gold == [
        {
            "order_date": "2026-01-05",
            "country": "IN",
            "order_count": 2,
            "unique_customers": 1,
            "total_revenue": 150.0,
            "avg_order_value": 75.0,
        }
    ]
