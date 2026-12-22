# Databricks Data Engineering Project: German energy pipeline

[![CI](https://github.com/govinda-74/Databricks-data-Engineering-project/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/govinda-74/Databricks-data-Engineering-project/actions/workflows/ci.yml)

A medallion (bronze / silver / gold) pipeline on Databricks Free Edition that
loads German electricity prices and generation (SMARD) and weather (Bright Sky).

![Dashboard: German electricity prices next to renewable share, wind and sun](docs/images/dashboard.png)

**What the data shows (18 Nov 2024 to 23 Dec 2026):** the average day-ahead price
falls from 276 EUR/MWh in hours when renewables make up under 20% of generation to
63 EUR/MWh when they make up 60% or more. The charts show what moves together, not
proof of cause. Details: [docs/gold-layer.md](docs/gold-layer.md).

## Layout

| Path | What it is |
|---|---|
| `setup/01_unity_catalog_setup.sql` | Creates the `energy` catalog, schemas and landing volume |
| `download_data.py` | Downloads raw data into a local `landing/` folder (not committed) |
| `src/ingest/bronze_autoloader.py` | Auto Loader notebook: landing volume to bronze tables |
| `src/sql/` | Gold: star schema and answer tables (SQL notebooks), see `docs/gold-layer.md` |
| `src/gdpr/` | Fake customers, email hashing and customer history, see `docs/gdpr.md` |
| `resources/masks.sql`, `resources/grants.sql` | Column masks, row filter and access rights |
| `dashboards/` | AI/BI dashboard definition |
| `resources/energy_job.yml` | The daily job (06:00 German time): download, bronze, silver, gold, dashboard. See `docs/orchestration.md` |
| `resources/silver_pipeline.yml` | The Lakeflow pipeline that builds silver |
| `.github/workflows/ci.yml`, `ci/` | Tests every change and deploys `main` to Databricks, see `docs/ci-cd.md` |
| `src/perf/` | Speed measurements and Delta features, see `docs/performance.md` |
| `submit_job.py` | Starts one of the `*_job.json` files as a one-time job, filling in your user name |
| `databricks.yml` | Bundle config for deploying with the Databricks CLI |
| `docs/` | Project plan and data source guide |

The raw files the pipeline was built with are in `landing/`. New data no longer needs a
manual download: the daily job fetches it straight into `/Volumes/energy/bronze/landing/`.

## Privacy (GDPR / DSGVO)

**The customer and smart meter data is fake**, made with the Faker library. It is there to show how
personal data can be handled in Unity Catalog:

- Emails are replaced by a salted SHA-256 hash. The salt is a Databricks secret, not in this repo.
- Names and postal codes are masked unless the reader is in a special group.
- A row filter shows people only the customers of their own region.
- `dim_customer` keeps every change of tariff or address (SCD Type 2).
- Analysts can read gold only, never the raw data.

![Lineage graph: silver customers feeds dim_customer, which feeds fact_consumption_daily](docs/images/lineage.png)

*Unity Catalog records by itself how the tables feed each other. Owner names are removed from the picture.*

Details: [docs/gdpr.md](docs/gdpr.md).

## Data sources and licences

- Electricity prices and generation: Bundesnetzagentur | SMARD.de, licensed under
  [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
- Weather: Deutscher Wetterdienst (DWD), retrieved through the
  [Bright Sky](https://brightsky.dev/) API. Source: Deutscher Wetterdienst.
