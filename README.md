# medallion_archi_demo

Starter **Azure Databricks Medallion Architecture** (`Bronze -> Silver -> Gold`) template built with **Databricks Asset Bundles (DABs)**, a testable Python wheel package, and side-by-side **GitHub Actions** + **Azure DevOps** CI/CD pipelines.

Designed so you can learn CI/CD from **0 to 100** locally first (no Azure Databricks workspace required), then plug in workspace secrets to unlock live automated deployments.

## Architecture

```mermaid
flowchart LR
    Raw["data/raw/orders.csv"] --> Bronze["Bronze: orders_bronze<br/>(raw + lineage metadata)"]
    Bronze --> Silver["Silver: orders_silver<br/>(cleaned, typed, deduplicated)"]
    Bronze --> Quarantine["Quarantine: orders_quarantine<br/>(missing IDs, invalid/negative amounts)"]
    Silver --> Gold["Gold: gold_daily_revenue<br/>(daily country KPIs)"]
    Gold --> Check["Notebook Task:<br/>03_gold_quality_check.py"]
```

## Project Layout

```text
├── .github/workflows/
│   ├── ci.yml                     # Lint, pytest, wheel build, local smoke run, conditional DAB validate
│   └── cd.yml                     # Multi-env deploy (dev -> staging -> prod) via DABs
├── azure-pipelines.yml            # Side-by-side Azure DevOps equivalent of ci.yml + cd.yml
├── databricks.yml                 # Databricks Asset Bundle root (dev / staging / prod targets)
├── resources/
│   └── medallion_job.yml          # Lakeflow Job: 3 Python wheel tasks + 1 notebook quality gate
├── notebooks/
│   └── 03_gold_quality_check.py   # Downstream Databricks notebook task
├── data/raw/orders.csv            # Sample orders dataset with intentional quality edge cases
├── src/medallion_demo/
│   ├── config.py                  # Environment & Unity Catalog table resolver
│   ├── transforms.py              # Pure Python Medallion transforms (fast local/CI unit tests)
│   ├── spark_transforms.py        # PySpark DataFrame transforms for Azure Databricks runtime
│   └── jobs.py                    # Wheel & local CLI entrypoints
├── tests/
│   ├── test_transforms.py         # Unit tests
│   └── test_pipeline_e2e.py       # End-to-end local pipeline + DAB YAML checks
└── pyproject.toml                 # Package metadata, console scripts, pytest & ruff config
```

---

## Quick Start (Local — Works Without Databricks)

```powershell
# 1. Create and activate virtual environment (placed outside OneDrive to avoid Windows Store Python permission issues)
py -3.10 -m venv "$env:USERPROFILE\.venvs\medallion_archi_demo"
& "$env:USERPROFILE\.venvs\medallion_archi_demo\Scripts\Activate.ps1"

# 2. Install package with dev/test tools
python -m pip install -e ".[dev]"

# 3. Run CI quality checks locally (exact same checks GitHub Actions / Azure DevOps run)
ruff check .
ruff format --check .
pytest -v

# 4. Run the Bronze -> Silver -> Gold pipeline locally
medallion-local --input data/raw/orders.csv --output data/local_lake --env dev

# 5. Build the Databricks deployment wheel
python -m build --wheel
```

Inspect generated local outputs under `data/local_lake/dev/` (`bronze/`, `silver/`, `gold/`).

---

## CI/CD Roadmap: 0 to 100

| Stage | Milestone | What You Learn & Run |
| --- | --- | --- |
| **0** | **Local Dev & Git** | Create a `feature/...` branch, edit `transforms.py`, run `medallion-local` and `pytest` before committing. |
| **25** | **Continuous Integration (CI)** | Open a PR to `main`. `.github/workflows/ci.yml` (or `azure-pipelines.yml` `CI_Quality_And_Build`) automatically runs `ruff`, `pytest`, builds the `.whl`, and smoke-tests the pipeline. |
| **50** | **Packaging & IaC (DABs)** | Understand how `pyproject.toml` console scripts (`medallion-bronze`, `medallion-silver`, `medallion-gold`) map to `python_wheel_task` inside [medallion_job.yml](resources/medallion_job.yml) and targets in [databricks.yml](databricks.yml). |
| **75** | **Connect Azure Databricks** | Install Databricks CLI (`winget install Databricks.DatabricksCLI`), configure Microsoft Entra Service Principal OAuth M2M (`DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`), and run `databricks bundle validate -t dev`. |
| **100** | **Multi-Env CD & Approvals** | Enable `ENABLE_DATABRICKS_CD=true`. Merges to `main` validate, deploy, and smoke-run `dev`; manual promotion to `prod` requires approval on the `prod` / `databricks-prod` environment. |

---

## GitHub Actions vs Azure DevOps Setup

Both platforms run identical steps when you connect an Azure Databricks workspace:

| Setting | GitHub Actions | Azure DevOps |
| --- | --- | --- |
| **Pipeline file** | [.github/workflows/ci.yml](.github/workflows/ci.yml) & [.github/workflows/cd.yml](.github/workflows/cd.yml) | [azure-pipelines.yml](azure-pipelines.yml) |
| **Enable CD flag** | Repo Variable `ENABLE_DATABRICKS_CD` = `true` | Pipeline Variable `ENABLE_DATABRICKS_CD` = `true` |
| **Workspace URL** | Environment Secret `DATABRICKS_HOST` | Variable Group secret `DATABRICKS_HOST` |
| **Auth (OAuth M2M)** | Secrets `DATABRICKS_CLIENT_ID` & `DATABRICKS_CLIENT_SECRET` | Secrets `DATABRICKS_CLIENT_ID` & `DATABRICKS_CLIENT_SECRET` |
| **Prod approval gate** | GitHub Environment `prod` -> Required reviewers | Azure DevOps Environment `databricks-prod` -> Approvals |

### Useful Databricks CLI Commands (Stage 75 -> 100)

```powershell
# Validate bundle configuration against target workspace
databricks bundle validate --strict -t dev

# Deploy wheel, notebooks, and job definition
databricks bundle deploy -t dev

# Trigger the deployed Lakeflow job
databricks bundle run medallion_pipeline_job -t dev

# Clean up dev bundle resources from workspace
databricks bundle destroy -t dev
```


# MY REPOSITORY
This is my sole Project for Pyspark in Github
