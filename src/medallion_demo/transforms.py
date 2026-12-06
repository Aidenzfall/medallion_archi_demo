"""Pure Python Medallion transformation logic (Bronze -> Silver -> Gold).

Keeping business and quality rules in pure functions makes unit tests fast and
deterministic without requiring a live Databricks cluster or JVM locally.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

ALLOWED_STATUSES = {"completed", "cancelled", "pending"}


def ingest_bronze_rows(
    rows: list[dict[str, Any]],
    source_file: str,
    ingested_at: str | None = None,
) -> list[dict[str, Any]]:
    """Enrich raw records with Bronze lineage metadata without altering source values."""
    timestamp = ingested_at or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    bronze_rows: list[dict[str, Any]] = []
    for row in rows:
        record = dict(row)
        record["_source_file"] = source_file
        record["_ingested_at"] = timestamp
        record["_layer"] = "bronze"
        bronze_rows.append(record)
    return bronze_rows


def _validate_and_normalize_row(row: dict[str, Any]) -> tuple[dict[str, Any] | None, str | None]:
    """Validate and standardize a single Bronze record for the Silver layer."""
    order_id = str(row.get("order_id") or "").strip()
    customer_id = str(row.get("customer_id") or "").strip()
    order_date = str(row.get("order_date") or "").strip()
    updated_at = str(row.get("updated_at") or "").strip()
    country = str(row.get("country") or "").strip().upper()
    status = str(row.get("status") or "").strip().lower()

    if not order_id:
        return None, "missing_order_id"
    if not customer_id:
        return None, "missing_customer_id"
    if not order_date:
        return None, "missing_order_date"
    if not country:
        return None, "missing_country"
    if status not in ALLOWED_STATUSES:
        return None, f"invalid_status:{status or 'empty'}"

    try:
        amount = round(float(str(row.get("amount", "")).strip()), 2)
    except ValueError:
        return None, "invalid_amount"

    if amount <= 0:
        return None, "non_positive_amount"

    cleaned = {
        "order_id": order_id,
        "customer_id": customer_id,
        "order_date": order_date,
        "updated_at": updated_at or order_date,
        "country": country,
        "status": status,
        "amount": amount,
    }
    return cleaned, None


def clean_silver_orders(
    bronze_rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Validate, standardize, and deduplicate Bronze orders into Silver and Quarantine sets."""
    latest_by_order_id: dict[str, dict[str, Any]] = {}
    quarantine_rows: list[dict[str, Any]] = []

    for raw in bronze_rows:
        cleaned, error_reason = _validate_and_normalize_row(raw)
        if error_reason is not None or cleaned is None:
            quarantined = dict(raw)
            quarantined["_quarantine_reason"] = error_reason
            quarantine_rows.append(quarantined)
            continue

        order_id = cleaned["order_id"]
        existing = latest_by_order_id.get(order_id)
        if existing is None or cleaned["updated_at"] >= existing["updated_at"]:
            latest_by_order_id[order_id] = cleaned

    silver_rows = sorted(
        latest_by_order_id.values(),
        key=lambda r: (r["order_date"], r["order_id"]),
    )
    return silver_rows, quarantine_rows


def aggregate_gold_daily_revenue(silver_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Aggregate completed Silver orders into Gold daily revenue metrics by country."""
    buckets: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)

    for row in silver_rows:
        if str(row.get("status", "")).lower() != "completed":
            continue
        key = (str(row["order_date"]), str(row["country"]))
        buckets[key].append(row)

    gold_rows: list[dict[str, Any]] = []
    for (order_date, country), group in sorted(buckets.items()):
        total_revenue = round(sum(float(item["amount"]) for item in group), 2)
        order_count = len(group)
        unique_customers = len({str(item["customer_id"]) for item in group})
        avg_order_value = round(total_revenue / order_count, 2)
        gold_rows.append(
            {
                "order_date": order_date,
                "country": country,
                "order_count": order_count,
                "unique_customers": unique_customers,
                "total_revenue": total_revenue,
                "avg_order_value": avg_order_value,
            }
        )
    return gold_rows
