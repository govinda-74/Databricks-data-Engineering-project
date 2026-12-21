# Databricks Data Engineering Project: German energy pipeline

A medallion (bronze / silver / gold) pipeline on Databricks Free Edition that
loads German electricity prices and generation (SMARD) and weather (Bright Sky).

## Layout

| Path | What it is |
|---|---|
| `setup/01_unity_catalog_setup.sql` | Creates the `energy` catalog, schemas and landing volume |
| `download_data.py` | Downloads raw data into a local `landing/` folder (not committed) |
| `src/ingest/bronze_autoloader.py` | Auto Loader notebook: landing volume to bronze tables |
| `databricks.yml` | Bundle config for deploying with the Databricks CLI |
| `docs/` | Project plan and data source guide |

Raw data files are never committed: run `download_data.py` locally and upload
them to `/Volumes/energy/bronze/landing/`.
