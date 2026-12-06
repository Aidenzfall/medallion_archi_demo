"""Environment and runtime configuration for the Medallion pipeline."""

from __future__ import annotations

from dataclasses import dataclass

VALID_ENVS = ("dev", "staging", "prod")


@dataclass(frozen=True)
class EnvironmentConfig:
    """Target catalog, schema, and table names for a given deployment environment."""

    env: str
    catalog: str
    schema: str

    @property
    def bronze_table(self) -> str:
        return f"{self.catalog}.{self.schema}.orders_bronze"

    @property
    def silver_table(self) -> str:
        return f"{self.catalog}.{self.schema}.orders_silver"

    @property
    def quarantine_table(self) -> str:
        return f"{self.catalog}.{self.schema}.orders_quarantine"

    @property
    def gold_table(self) -> str:
        return f"{self.catalog}.{self.schema}.gold_daily_revenue"


def get_env_config(
    env: str = "dev",
    catalog: str | None = None,
    schema: str = "medallion_demo",
) -> EnvironmentConfig:
    """Return environment configuration with sensible defaults per deployment stage."""
    normalized_env = env.strip().lower()
    if normalized_env not in VALID_ENVS:
        raise ValueError(f"Unsupported env '{env}'. Expected one of: {', '.join(VALID_ENVS)}")

    resolved_catalog = catalog or f"{normalized_env}_catalog"
    return EnvironmentConfig(env=normalized_env, catalog=resolved_catalog, schema=schema)
