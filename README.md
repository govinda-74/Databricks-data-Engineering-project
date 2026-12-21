# Databricks Data Engineering Project: German energy pipeline

A medallion (bronze / silver / gold) pipeline on Databricks Free Edition that
loads German electricity prices and generation (SMARD) and weather (Bright Sky).

## Layout

| Path | What it is |
|---|---|
| `setup/01_unity_catalog_setup.sql` | Creates the `energy` catalog, schemas and landing volume |
| `download_data.py` | Downloads raw data into a local `landing/` folder (not committed) |
| `src/ingest/bronze_autoloader.py` | Auto Loader notebook: landing volume to bronze tables |
| `src/sql/` | Gold: star schema and answer tables (SQL notebooks), see `docs/gold-layer.md` |
| `dashboards/` | AI/BI dashboard definition |
| `databricks.yml` | Bundle config for deploying with the Databricks CLI |
| `docs/` | Project plan and data source guide |

The raw files the pipeline was built with are in `landing/`. To refresh them,
run `download_data.py` and upload the folder to `/Volumes/energy/bronze/landing/`.

## Data sources and licences

- Electricity prices and generation: Bundesnetzagentur | SMARD.de, licensed under
  [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
- Weather: Deutscher Wetterdienst (DWD), retrieved through the
  [Bright Sky](https://brightsky.dev/) API. Source: Deutscher Wetterdienst.
