"""CLI and Databricks Python wheel entry points for the Medallion pipeline."""

from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
from typing import Any

from medallion_demo.config import EnvironmentConfig, get_env_config
from medallion_demo.transforms import (
    aggregate_gold_daily_revenue,
    clean_silver_orders,
    ingest_bronze_rows,
)


def _read_csv_rows(csv_path: Path) -> list[dict[str, Any]]:
    with csv_path.open("r", encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def _write_csv_rows(output_path: Path, rows: list[dict[str, Any]]) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        output_path.write_text("", encoding="utf-8")
        return
    fieldnames = list(rows[0].keys())
    with output_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def _write_json_rows(output_path: Path, rows: list[dict[str, Any]]) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(rows, indent=2), encoding="utf-8")


def _read_json_rows(input_path: Path) -> list[dict[str, Any]]:
    return json.loads(input_path.read_text(encoding="utf-8"))


def run_local_bronze(input_csv: Path, lake_dir: Path, cfg: EnvironmentConfig) -> Path:
    """Ingest raw CSV into the local Bronze layer."""
    raw_rows = _read_csv_rows(input_csv)
    bronze_rows = ingest_bronze_rows(raw_rows, source_file=str(input_csv.name))
    out_file = lake_dir / cfg.env / "bronze" / "orders_bronze.json"
    _write_json_rows(out_file, bronze_rows)
    return out_file


def run_local_silver(lake_dir: Path, cfg: EnvironmentConfig) -> tuple[Path, Path]:
    """Clean and deduplicate local Bronze records into Silver and Quarantine outputs."""
    bronze_file = lake_dir / cfg.env / "bronze" / "orders_bronze.json"
    bronze_rows = _read_json_rows(bronze_file)
    silver_rows, quarantine_rows = clean_silver_orders(bronze_rows)

    silver_file = lake_dir / cfg.env / "silver" / "orders_silver.json"
    quarantine_file = lake_dir / cfg.env / "silver" / "orders_quarantine.json"
    _write_json_rows(silver_file, silver_rows)
    _write_json_rows(quarantine_file, quarantine_rows)
    return silver_file, quarantine_file


def run_local_gold(lake_dir: Path, cfg: EnvironmentConfig) -> Path:
    """Aggregate local Silver records into Gold daily revenue CSV and JSON."""
    silver_file = lake_dir / cfg.env / "silver" / "orders_silver.json"
    silver_rows = _read_json_rows(silver_file)
    gold_rows = aggregate_gold_daily_revenue(silver_rows)

    gold_json = lake_dir / cfg.env / "gold" / "gold_daily_revenue.json"
    gold_csv = lake_dir / cfg.env / "gold" / "gold_daily_revenue.csv"
    _write_json_rows(gold_json, gold_rows)
    _write_csv_rows(gold_csv, gold_rows)
    return gold_csv


def run_local_medallion(
    input_csv: Path,
    lake_dir: Path,
    env: str = "dev",
    catalog: str | None = None,
    schema: str = "medallion_demo",
) -> dict[str, int]:
    """Execute the full Bronze -> Silver -> Gold pipeline locally and return row counts."""
    cfg = get_env_config(env=env, catalog=catalog, schema=schema)
    bronze_path = run_local_bronze(input_csv, lake_dir, cfg)
    silver_path, quarantine_path = run_local_silver(lake_dir, cfg)
    gold_path = run_local_gold(lake_dir, cfg)

    bronze_count = len(_read_json_rows(bronze_path))
    silver_count = len(_read_json_rows(silver_path))
    quarantine_count = len(_read_json_rows(quarantine_path))
    gold_count = len(_read_json_rows(gold_path.with_suffix(".json")))
    return {
        "bronze": bronze_count,
        "silver": silver_count,
        "quarantine": quarantine_count,
        "gold": gold_count,
    }


def _run_spark_stage(stage: str, cfg: EnvironmentConfig, input_path: str) -> None:
    """Run a single Medallion stage on Databricks Spark + Delta Lake."""
    from medallion_demo.spark_transforms import (
        add_bronze_metadata,
        bronze_to_silver_df,
        get_or_create_spark,
        silver_to_gold_df,
    )

    spark = get_or_create_spark(f"medallion-{stage}-{cfg.env}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.catalog}.{cfg.schema}")

    if stage == "bronze":
        raw_df = spark.read.option("header", True).csv(input_path)
        bronze_df = add_bronze_metadata(raw_df, source_file=input_path)
        bronze_df.write.mode("overwrite").saveAsTable(cfg.bronze_table)
    elif stage == "silver":
        bronze_df = spark.table(cfg.bronze_table)
        silver_df, quarantine_df = bronze_to_silver_df(bronze_df)
        silver_df.write.mode("overwrite").saveAsTable(cfg.silver_table)
        quarantine_df.write.mode("overwrite").saveAsTable(cfg.quarantine_table)
    elif stage == "gold":
        silver_df = spark.table(cfg.silver_table)
        gold_df = silver_to_gold_df(silver_df)
        gold_df.write.mode("overwrite").saveAsTable(cfg.gold_table)
    else:
        raise ValueError(f"Unknown stage: {stage}")


def _build_parser(description: str) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--env", default="dev", help="Deployment target: dev, staging, or prod")
    parser.add_argument("--catalog", default=None, help="Target Unity Catalog name")
    parser.add_argument("--schema", default="medallion_demo", help="Target schema name")
    parser.add_argument(
        "--mode",
        choices=("local", "spark"),
        default="local",
        help="Execution engine: local Python or Databricks Spark",
    )
    parser.add_argument("--input", default="data/raw/orders.csv", help="Raw orders CSV path")
    parser.add_argument("--output", default="data/local_lake", help="Local output root directory")
    return parser


def run_bronze_cli(argv: list[str] | None = None) -> None:
    args = _build_parser("Run Medallion Bronze ingestion").parse_args(argv)
    cfg = get_env_config(args.env, args.catalog, args.schema)
    if args.mode == "spark":
        _run_spark_stage("bronze", cfg, args.input)
        return
    out_path = run_local_bronze(Path(args.input), Path(args.output), cfg)
    print(f"[bronze:{cfg.env}] wrote {out_path}")


def run_silver_cli(argv: list[str] | None = None) -> None:
    args = _build_parser("Run Medallion Silver cleaning").parse_args(argv)
    cfg = get_env_config(args.env, args.catalog, args.schema)
    if args.mode == "spark":
        _run_spark_stage("silver", cfg, args.input)
        return
    silver_path, quarantine_path = run_local_silver(Path(args.output), cfg)
    print(f"[silver:{cfg.env}] wrote {silver_path} and {quarantine_path}")


def run_gold_cli(argv: list[str] | None = None) -> None:
    args = _build_parser("Run Medallion Gold aggregation").parse_args(argv)
    cfg = get_env_config(args.env, args.catalog, args.schema)
    if args.mode == "spark":
        _run_spark_stage("gold", cfg, args.input)
        return
    gold_path = run_local_gold(Path(args.output), cfg)
    print(f"[gold:{cfg.env}] wrote {gold_path}")


def run_local_cli(argv: list[str] | None = None) -> None:
    args = _build_parser("Run full local Bronze -> Silver -> Gold pipeline").parse_args(argv)
    counts = run_local_medallion(
        input_csv=Path(args.input),
        lake_dir=Path(args.output),
        env=args.env,
        catalog=args.catalog,
        schema=args.schema,
    )
    print(
        f"[medallion:{args.env}] bronze={counts['bronze']} "
        f"silver={counts['silver']} quarantine={counts['quarantine']} gold={counts['gold']}"
    )
