# Silver layer

Code: `src/silver/silver_transform.py` (a Databricks notebook). It reads the bronze tables and writes three silver tables in `energy.silver`.

## The tables in plain words

**`energy.silver.smard_hourly`**: every SMARD number on its own row. One row = one series (for example `solar` or `price_day_ahead`) in one hour. Columns: `series_name`, `category` (price or generation), `is_renewable`, the time columns below, `value`, `unit` (EUR/MWh for the price, MWh for generation). Key: `series_name` + `ts_utc`.

**`energy.silver.weather_hourly`**: the weather in each city, one row per city per hour. Columns: `city`, `station_id`, the time columns, then `temperature` (°C), `wind_speed` and `wind_gust_speed` (km/h), `wind_direction` (degrees), `cloud_cover` (%), `sunshine` (minutes in the hour), `solar` (radiation, kWh/m²), `precipitation` (mm), `relative_humidity` (%), `pressure_msl` (hPa), `condition`. Key: `city` + `ts_utc`.

**`energy.silver.energy_hourly`**: the same SMARD data turned sideways, so one row is one hour for all of Germany: `price_eur_mwh`, one `<source>_mwh` column per energy source, `renewable_mwh`, `total_generation_mwh`, `renewable_share` (0 to 1), and `is_complete` (true when every source has a value for that hour). This is the table gold will mostly use.

It also carries the **weather averaged across the 6 cities** for the same hour: `avg_temperature_c`, `avg_wind_speed_kmh`, `avg_cloud_cover_pct`, `avg_sunshine_min`, `avg_solar_kwh_m2`, `avg_precipitation_mm`, and `weather_cities` (how many cities reported, 0 to 6). The match is on the exact UTC hour. Every energy hour is kept: an hour with no weather yet gets empty weather columns and `weather_cities = 0`. A city with a missing reading is left out of that average instead of counting as 0.

On the sample data, 650 of the 696 hours have weather from all 6 cities. The 46 hours without it come after 20 Dec 00:00 UTC, where the price data runs on but the weather download stops. As a sanity check, onshore wind generation and average wind speed have a correlation of 0.86, and solar generation and average solar radiation have 0.84.

## Time columns (all three tables)

| Column | Meaning |
|---|---|
| `ts_utc` | The exact moment, in UTC. Never ambiguous; use it for joins. |
| `ts_berlin` | German wall-clock time (`TIMESTAMP_NTZ`, no zone attached). |
| `utc_offset_hours` | 1 in winter (CET), 2 in summer (CEST). |
| `date_berlin`, `hour_berlin` | Berlin date and hour, handy for daily charts. |

On the last Sunday of October the clock goes from 03:00 back to 02:00, so Berlin has two hours labelled 02:00. They have different `ts_utc` and different `utc_offset_hours` (2, then 1), so they stay separate rows. Checked on the SQL warehouse: 2026-10-25 00:00 UTC and 01:00 UTC both show as 02:00 in Berlin, with offsets 2 and 1.

## Cleaning rules

- Hours SMARD has not published yet (value `null`) are dropped.
- Weather rows where the station reported nothing at all are dropped; rows with some missing values are kept.
- Each Bright Sky day file also holds the next day's 00:00. The copy from that day's own file wins.
- When the same SMARD hour arrives twice (the newest week is downloaded again every day), the copy from the newest file wins.

## How MERGE keeps it duplicate-free

Each run reads only bronze rows loaded since the last silver run, cleans them, then `MERGE`s them into silver on the key: new hours are inserted, hours whose values changed are updated, unchanged hours are left alone. `energy_hourly` is rebuilt in full each run from `smard_hourly`, because it is small.

The notebook ends with a check that fails the run if any key appears twice.

Bronze change that goes with this: `src/ingest/bronze_autoloader.py` now sets `cloudFiles.allowOverwrites`, so a re-downloaded file that replaces an old one is loaded again instead of skipped.

## Results on the sample data (4 weeks, 21 Dec 2026)

| Table | Rows |
|---|---|
| `smard_hourly` | 7,797 (8,064 points minus 267 unpublished nulls) |
| `weather_hourly` | 4,038 (6 cities × 28 days × 24 h, plus the final midnight) |
| `energy_hourly` | 696 hours |

Tests run: a second run changed nothing (MERGE inserted 0, updated 0), and re-uploading the newest price week gave 24 source rows, 0 inserted, 0 updated, 0 duplicates.

## How to run it

One-time run on serverless, from `D:\databricks\energy-pipeline`, after uploading the notebook to `/Workspace/Users/<you>/energy-pipeline/src/silver/silver_transform`:

```
databricks jobs submit --json @silver_submit.json --profile free-edition
```

where `silver_submit.json` has one `notebook_task` pointing at that path (no cluster settings: Free Edition runs it on serverless).

## Lakeflow pipeline version

`src/pipelines/silver_pipeline.py` builds the same three tables as a **Lakeflow Spark Declarative Pipeline** named `energy_silver_pipeline` (serverless, triggered, settings in `resources/silver_pipeline.yml`). It writes to its own schema, `energy.silver_lakeflow`. The notebook keeps writing to `energy.silver`; both versions are kept on purpose (decided 21 Dec 2026), so the two approaches can be compared side by side.

In a notebook you say *how* to do each step. In a pipeline you *declare* what each table should contain, and Databricks works out the order, remembers which bronze rows it has already read, and records data quality numbers on every run.

| Pipeline object | Kind | What it does |
|---|---|---|
| `smard_points_view`, `weather_points_view` | temporary views (not saved) | read only *new* bronze rows (a stream) and explode them into hourly rows |
| `smard_hourly`, `weather_hourly` | streaming tables, filled by **AUTO CDC** | the pipeline's built-in MERGE: one row per key, the newest copy wins (`sequence_by`) |
| `energy_hourly` | materialized view | pivot plus weather join, recomputed from the two tables above |
| `dq_duplicate_hours` | private materialized view | a check that fails the run if any hour appears twice |

The transformation logic is shared: the pipeline imports `src/silver/silver_functions.py` (its `root_path`), the same file the notebook and pytest use.

**Expectations** (data quality rules):

| Rule | On | Action when broken |
|---|---|---|
| `timestamp_present`, `value_published` | SMARD rows | drop the row (unpublished hours) |
| `price_in_range` (-500 to 1,000 EUR/MWh), `generation_not_negative` | SMARD rows | warn only (row kept, counted) |
| `timestamp_present`, `any_measure_present` | weather rows | drop the row |
| `temperature_plausible` (-40 to 45 °C) | weather rows | warn only |
| `renewable_share_valid` (0 to 1) | `energy_hourly` | warn only |
| `no_duplicate_hours` | `dq_duplicate_hours` | **fail** the update |

First results (21 Dec 2026): the pipeline's tables match the notebook's exactly (7,797 / 4,038 / 696 rows, 0 differing rows). `value_published` dropped 411 empty SMARD hours (the 267 in the four weekly files plus 144 from the re-uploaded price week), no hour appeared twice, and no real price or generation value was out of range (prices ran 105.96 to 936.87 EUR/MWh). A second run changed nothing.

To see the graph and the quality numbers: Databricks sidebar → **Jobs & Pipelines** → `energy_silver_pipeline` → pick the latest update, then click a table and open **Data quality**.

To run it from PowerShell:

```
databricks pipelines start-update df42ff15-67c4-41e9-bebc-db27fac6da10 --profile free-edition
```

Never pass `--full-refresh` unless you mean to rebuild the tables from scratch.

## Tests

The transformation functions live in `src/silver/silver_functions.py`; the notebook imports them, and `tests/test_silver_functions.py` checks them with tiny hand-made tables (15 tests: both clock changes, unpublished hours, re-downloaded weeks, the weather midnight repeat, empty weather rows, renewable share, weather averaging and the join).

GitHub runs them on every change (see [ci-cd.md](ci-cd.md)). They can also run on Databricks, so nothing needs installing on the PC. `tests/run_tests` (a notebook) installs pytest for its own session only and runs every test.

- **In the workspace:** Workspace → Users → your email → energy-pipeline → tests → `run_tests` → **Run all**. The last cell prints PASSED or FAILED for each test.
- **From PowerShell** in `D:\databricks\energy-pipeline`:

  ```
  python submit_job.py tests/run_tests_job.json
  ```

  It ends with `SUCCESS` when all tests pass. Change a test or function locally? Upload it first, e.g.
  `databricks workspace import /Workspace/Users/<you>/energy-pipeline/tests/test_silver_functions.py --file tests/test_silver_functions.py --format AUTO --overwrite --profile free-edition`.
