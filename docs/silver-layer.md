# Silver layer

Code: `src/silver/silver_transform.py` (a Databricks notebook). It reads the bronze tables and writes three silver tables in `energy.silver`.

## The tables in plain words

**`energy.silver.smard_hourly`**: every SMARD number on its own row. One row = one series (for example `solar` or `price_day_ahead`) in one hour. Columns: `series_name`, `category` (price or generation), `is_renewable`, the time columns below, `value`, `unit` (EUR/MWh for the price, MWh for generation). Key: `series_name` + `ts_utc`.

**`energy.silver.weather_hourly`**: the weather in each city, one row per city per hour. Columns: `city`, `station_id`, the time columns, then `temperature` (°C), `wind_speed` and `wind_gust_speed` (km/h), `wind_direction` (degrees), `cloud_cover` (%), `sunshine` (minutes in the hour), `solar` (radiation, kWh/m²), `precipitation` (mm), `relative_humidity` (%), `pressure_msl` (hPa), `condition`. Key: `city` + `ts_utc`.

**`energy.silver.energy_hourly`**: the same SMARD data turned sideways, so one row is one hour for all of Germany: `price_eur_mwh`, one `<source>_mwh` column per energy source, `renewable_mwh`, `total_generation_mwh`, `renewable_share` (0 to 1), and `is_complete` (true when every source has a value for that hour). This is the table gold will mostly use.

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

## Still to do in phase 3

- pytest tests for `flatten_smard`, `flatten_weather`, `pivot_energy` and `add_time_columns`.
- Move the logic into a Lakeflow Declarative Pipeline with expectations.
- Join weather averaged across stations onto `energy_hourly`.
