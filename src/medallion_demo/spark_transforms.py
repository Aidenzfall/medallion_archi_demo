"""PySpark DataFrame transformations for execution on Azure Databricks clusters.

PySpark is imported lazily inside functions so local unit tests and non-Spark
environments can import this package without requiring a JVM.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def add_bronze_metadata(df: DataFrame, source_file: str) -> DataFrame:
    """Attach Bronze ingestion metadata columns to a raw DataFrame."""
    from pyspark.sql import functions as F

    return (
        df.withColumn("_source_file", F.lit(source_file))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_layer", F.lit("bronze"))
    )


def bronze_to_silver_df(bronze_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Normalize, validate, and deduplicate Bronze orders into (silver_df, quarantine_df)."""
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    standardized = (
        bronze_df.withColumn("order_id", F.trim(F.col("order_id")))
        .withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("order_date", F.trim(F.col("order_date")))
        .withColumn("updated_at", F.trim(F.col("updated_at")))
        .withColumn("country", F.upper(F.trim(F.col("country"))))
        .withColumn("status", F.lower(F.trim(F.col("status"))))
        .withColumn("amount", F.col("amount").cast("double"))
    )

    valid_condition = (
        F.col("order_id").isNotNull()
        & (F.col("order_id") != "")
        & F.col("customer_id").isNotNull()
        & (F.col("customer_id") != "")
        & F.col("order_date").isNotNull()
        & (F.col("order_date") != "")
        & F.col("country").isNotNull()
        & (F.col("country") != "")
        & F.col("status").isin("completed", "cancelled", "pending")
        & F.col("amount").isNotNull()
        & (F.col("amount") > 0)
    )

    quarantine_df = standardized.filter(~valid_condition).withColumn(
        "_quarantine_reason",
        F.when(F.col("customer_id").isNull() | (F.col("customer_id") == ""), "missing_customer_id")
        .when(F.col("amount").isNull(), "invalid_amount")
        .when(F.col("amount") <= 0, "non_positive_amount")
        .otherwise("failed_validation"),
    )

    dedup_window = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc_nulls_last())
    silver_df = (
        standardized.filter(valid_condition)
        .withColumn("_row_num", F.row_number().over(dedup_window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num", "_source_file", "_ingested_at", "_layer")
        .withColumn("amount", F.round(F.col("amount"), 2))
    )
    return silver_df, quarantine_df


def silver_to_gold_df(silver_df: DataFrame) -> DataFrame:
    """Aggregate completed Silver orders into Gold daily revenue by country."""
    from pyspark.sql import functions as F

    return (
        silver_df.filter(F.col("status") == "completed")
        .groupBy("order_date", "country")
        .agg(
            F.count("*").alias("order_count"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.round(F.sum("amount"), 2).alias("total_revenue"),
            F.round(F.avg("amount"), 2).alias("avg_order_value"),
        )
        .orderBy("order_date", "country")
    )


def get_or_create_spark(app_name: str = "medallion_demo") -> SparkSession:
    """Create or retrieve the active SparkSession."""
    from pyspark.sql import SparkSession

    return SparkSession.builder.appName(app_name).getOrCreate()
