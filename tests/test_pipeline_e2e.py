"""End-to-end local pipeline and Databricks Asset Bundle configuration checks."""

from __future__ import annotations

import json
from pathlib import Path

import yaml

from medallion_demo.jobs import run_local_medallion

REPO_ROOT = Path(__file__).resolve().parent.parent


def test_end_to_end_local_medallion_pipeline(tmp_path: Path) -> None:
    raw_csv = REPO_ROOT / "data" / "raw" / "orders.csv"
    counts = run_local_medallion(input_csv=raw_csv, lake_dir=tmp_path, env="dev")

    # 12 raw rows -> 1 duplicate collapsed + 3 invalid quarantined = 8 Silver rows
    assert counts == {
        "bronze": 12,
        "silver": 8,
        "quarantine": 3,
        "gold": 5,
    }

    gold_file = tmp_path / "dev" / "gold" / "gold_daily_revenue.json"
    gold_rows = json.loads(gold_file.read_text(encoding="utf-8"))
    by_key = {(r["order_date"], r["country"]): r for r in gold_rows}

    assert by_key[("2026-01-05", "US")]["total_revenue"] == 99.99
    assert by_key[("2026-01-07", "UK")]["order_count"] == 2
    assert by_key[("2026-01-07", "UK")]["total_revenue"] == 200.0


def test_databricks_bundle_yaml_structure() -> None:
    bundle = yaml.safe_load((REPO_ROOT / "databricks.yml").read_text(encoding="utf-8"))
    job_cfg = yaml.safe_load(
        (REPO_ROOT / "resources" / "medallion_job.yml").read_text(encoding="utf-8")
    )

    assert bundle["bundle"]["name"] == "medallion_archi_demo"
    assert {"dev", "staging", "prod"}.issubset(bundle["targets"].keys())
    assert bundle["artifacts"]["default"]["type"] == "whl"

    tasks = job_cfg["resources"]["jobs"]["medallion_pipeline_job"]["tasks"]
    task_keys = [task["task_key"] for task in tasks]
    assert task_keys == ["bronze_ingest", "silver_clean", "gold_aggregate", "gold_quality_check"]
