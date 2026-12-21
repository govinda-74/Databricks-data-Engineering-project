-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Gold 1: star schema
-- MAGIC
-- MAGIC A star schema has **fact** tables (the measurements) in the middle and **dimension**
-- MAGIC tables (the who / what / when / where) around them.
-- MAGIC
-- MAGIC | Table | One row per | Answers |
-- MAGIC |---|---|---|
-- MAGIC | `dim_date` | calendar day | when? (weekday, month, weekend) |
-- MAGIC | `dim_energy_source` | energy source | what? (solar, lignite, renewable or not) |
-- MAGIC | `dim_weather_station` | weather station | where? (city, coordinates) |
-- MAGIC | `fact_energy_hourly` | hour **and** energy source | how much was generated, at what price? |
-- MAGIC | `fact_weather_hourly` | hour **and** city | what was the weather? |
-- MAGIC
-- MAGIC Weather gets its own fact table because it is measured per city, while generation is
-- MAGIC measured per energy source. Mixing them in one table would multiply the rows.
-- MAGIC
-- MAGIC The tables are refilled in full on every run, so running this notebook twice is safe.

-- COMMAND ----------

-- Which silver tables to read: energy.silver_lakeflow (pipeline) or energy.silver (notebook).
CREATE WIDGET TEXT silver_schema DEFAULT 'energy.silver_lakeflow';

-- COMMAND ----------

SET TIME ZONE 'UTC';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS energy.gold.dim_date (
  date_key INT NOT NULL COMMENT 'Berlin date as a number, e.g. 20261221',
  date DATE NOT NULL,
  year INT, quarter INT, month INT, month_name STRING, iso_week INT,
  day_of_month INT, day_of_week INT COMMENT '1 = Monday, 7 = Sunday', day_name STRING,
  is_weekend BOOLEAN,
  CONSTRAINT dim_date_pk PRIMARY KEY (date_key)
) COMMENT 'One row per calendar day, whole years around the data';

-- COMMAND ----------

INSERT OVERWRITE energy.gold.dim_date
SELECT
  CAST(date_format(d, 'yyyyMMdd') AS INT),
  d,
  year(d), quarter(d), month(d), date_format(d, 'MMMM'), weekofyear(d),
  day(d), weekday(d) + 1, date_format(d, 'EEEE'),
  weekday(d) >= 5
FROM (
  SELECT explode(sequence(trunc(min(date_berlin), 'YEAR'),
                          date_sub(add_months(trunc(max(date_berlin), 'YEAR'), 12), 1))) AS d
  FROM (
    SELECT date_berlin FROM IDENTIFIER(:silver_schema || '.smard_hourly')
    UNION ALL
    SELECT date_berlin FROM IDENTIFIER(:silver_schema || '.weather_hourly')
  )
);

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS energy.gold.dim_energy_source (
  energy_source_key INT NOT NULL,
  series_name STRING NOT NULL COMMENT 'Name used in silver',
  source_name STRING, source_name_de STRING,
  source_group STRING COMMENT 'Wind, Solar, Other renewable, Coal, Gas, Other',
  is_renewable BOOLEAN,
  is_weather_dependent BOOLEAN COMMENT 'Output follows wind or sun',
  CONSTRAINT dim_energy_source_pk PRIMARY KEY (energy_source_key)
) COMMENT 'One row per energy source';

-- COMMAND ----------

-- Written by hand: this list only changes when a new source is added to the download.
INSERT OVERWRITE energy.gold.dim_energy_source VALUES
  (1,  'solar',              'Solar',              'Photovoltaik',             'Solar',           true,  true),
  (2,  'wind_onshore',       'Wind onshore',       'Wind Onshore',             'Wind',            true,  true),
  (3,  'wind_offshore',      'Wind offshore',      'Wind Offshore',            'Wind',            true,  true),
  (4,  'biomass',            'Biomass',            'Biomasse',                 'Other renewable', true,  false),
  (5,  'hydro',              'Hydro',              'Wasserkraft',              'Other renewable', true,  false),
  (6,  'other_renewable',    'Other renewable',    'Sonstige Erneuerbare',     'Other renewable', true,  false),
  (7,  'lignite',            'Lignite',            'Braunkohle',               'Coal',            false, false),
  (8,  'hard_coal',          'Hard coal',          'Steinkohle',               'Coal',            false, false),
  (9,  'natural_gas',        'Natural gas',        'Erdgas',                   'Gas',             false, false),
  (10, 'pumped_storage',     'Pumped storage',     'Pumpspeicher',             'Other',           false, false),
  (11, 'other_conventional', 'Other conventional', 'Sonstige Konventionelle',  'Other',           false, false);

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS energy.gold.dim_weather_station (
  weather_station_key BIGINT NOT NULL COMMENT 'Bright Sky source id, same as station_id in silver',
  city STRING, station_name STRING, dwd_station_id STRING,
  latitude DOUBLE, longitude DOUBLE, height_m DOUBLE,
  CONSTRAINT dim_weather_station_pk PRIMARY KEY (weather_station_key)
) COMMENT 'One row per DWD weather station that delivered readings';

-- COMMAND ----------

-- Station names and coordinates only exist in the raw files, so this one dimension reads bronze.
-- Only stations that silver really uses are kept.
INSERT OVERWRITE energy.gold.dim_weather_station
SELECT u.station_id, u.city, s.station_name, s.dwd_station_id, s.lat, s.lon, s.height
FROM (SELECT station_id, min(city) AS city
      FROM IDENTIFIER(:silver_schema || '.weather_hourly') GROUP BY station_id) u
LEFT JOIN (
  SELECT src.*
  FROM (SELECT explode(sources) AS src, _ingested_at FROM energy.bronze.weather_raw)
  QUALIFY row_number() OVER (PARTITION BY src.id ORDER BY _ingested_at DESC) = 1
) s ON s.id = u.station_id;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS energy.gold.fact_energy_hourly (
  ts_utc TIMESTAMP NOT NULL COMMENT 'Exact hour, use for joins',
  energy_source_key INT NOT NULL,
  date_key INT NOT NULL COMMENT 'Berlin date',
  hour_berlin INT, ts_berlin TIMESTAMP_NTZ, utc_offset_hours INT,
  generation_mwh DOUBLE COMMENT 'Empty when SMARD has not published the hour yet',
  price_eur_mwh DOUBLE COMMENT 'Day-ahead price of the hour, repeated on all 11 source rows: average it, never sum it',
  CONSTRAINT fact_energy_hourly_pk PRIMARY KEY (ts_utc, energy_source_key),
  CONSTRAINT fact_energy_date_fk FOREIGN KEY (date_key) REFERENCES energy.gold.dim_date (date_key),
  CONSTRAINT fact_energy_source_fk FOREIGN KEY (energy_source_key) REFERENCES energy.gold.dim_energy_source (energy_source_key)
) COMMENT 'One row per hour and energy source, for all of Germany';

-- COMMAND ----------

-- Every hour gets exactly one row per source, also when only the price is known so far.
INSERT OVERWRITE energy.gold.fact_energy_hourly
WITH smard AS (
  SELECT * FROM IDENTIFIER(:silver_schema || '.smard_hourly')
),
hours AS (
  SELECT DISTINCT ts_utc, ts_berlin, utc_offset_hours, date_berlin, hour_berlin FROM smard
)
SELECT
  h.ts_utc,
  d.energy_source_key,
  CAST(date_format(h.date_berlin, 'yyyyMMdd') AS INT),
  h.hour_berlin, h.ts_berlin, h.utc_offset_hours,
  g.value,
  p.value
FROM hours h
CROSS JOIN energy.gold.dim_energy_source d
LEFT JOIN smard g ON g.ts_utc = h.ts_utc AND g.series_name = d.series_name
LEFT JOIN smard p ON p.ts_utc = h.ts_utc AND p.series_name = 'price_day_ahead';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS energy.gold.fact_weather_hourly (
  ts_utc TIMESTAMP NOT NULL,
  city STRING NOT NULL,
  weather_station_key BIGINT NOT NULL,
  date_key INT NOT NULL COMMENT 'Berlin date',
  hour_berlin INT, ts_berlin TIMESTAMP_NTZ,
  temperature_c DOUBLE, wind_speed_kmh DOUBLE, cloud_cover_pct DOUBLE,
  sunshine_min DOUBLE COMMENT 'Minutes of sunshine in the hour',
  solar_kwh_m2 DOUBLE, precipitation_mm DOUBLE,
  CONSTRAINT fact_weather_hourly_pk PRIMARY KEY (ts_utc, city),
  CONSTRAINT fact_weather_date_fk FOREIGN KEY (date_key) REFERENCES energy.gold.dim_date (date_key),
  CONSTRAINT fact_weather_station_fk FOREIGN KEY (weather_station_key) REFERENCES energy.gold.dim_weather_station (weather_station_key)
) COMMENT 'One row per hour and city';

-- COMMAND ----------

INSERT OVERWRITE energy.gold.fact_weather_hourly
SELECT ts_utc, city, station_id, CAST(date_format(date_berlin, 'yyyyMMdd') AS INT), hour_berlin, ts_berlin,
       temperature, wind_speed, cloud_cover, sunshine, solar, precipitation
FROM IDENTIFIER(:silver_schema || '.weather_hourly');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Checks
-- MAGIC Databricks does not enforce primary and foreign keys (they are documentation), so we test
-- MAGIC them here. Any broken rule stops the run with an error.

-- COMMAND ----------

SELECT
  assert_true((SELECT count(*) = count(DISTINCT ts_utc, energy_source_key) FROM energy.gold.fact_energy_hourly), 'duplicate keys in fact_energy_hourly'),
  assert_true((SELECT count(*) = count(DISTINCT ts_utc, city) FROM energy.gold.fact_weather_hourly), 'duplicate keys in fact_weather_hourly'),
  assert_true((SELECT count(*) = count(DISTINCT weather_station_key) AND count(*) = count(station_name) FROM energy.gold.dim_weather_station), 'duplicate or unnamed weather station'),
  assert_true((SELECT count(*) FROM energy.gold.fact_energy_hourly f LEFT ANTI JOIN energy.gold.dim_date d USING (date_key)) = 0, 'energy date missing in dim_date'),
  assert_true((SELECT count(*) FROM energy.gold.fact_weather_hourly f LEFT ANTI JOIN energy.gold.dim_date d USING (date_key)) = 0, 'weather date missing in dim_date'),
  assert_true((SELECT count(*) FROM energy.gold.fact_weather_hourly f LEFT ANTI JOIN energy.gold.dim_weather_station s USING (weather_station_key)) = 0, 'station missing in dim_weather_station');

-- COMMAND ----------

-- Gold must hold exactly the same numbers as silver, and every silver source must be in dim_energy_source.
SELECT
  assert_true((SELECT count(*) FROM IDENTIFIER(:silver_schema || '.smard_hourly') s
               LEFT JOIN energy.gold.dim_energy_source d USING (series_name)
               WHERE s.category = 'generation' AND (d.series_name IS NULL OR d.is_renewable <> s.is_renewable)) = 0, 'energy source missing or classified differently'),
  assert_true((SELECT count(value) FROM IDENTIFIER(:silver_schema || '.smard_hourly') WHERE category = 'generation')
            = (SELECT count(generation_mwh) FROM energy.gold.fact_energy_hourly), 'generation row count differs from silver'),
  assert_true(abs((SELECT sum(value) FROM IDENTIFIER(:silver_schema || '.smard_hourly') WHERE category = 'generation')
                - (SELECT sum(generation_mwh) FROM energy.gold.fact_energy_hourly)) < 1, 'generation total differs from silver'),
  assert_true((SELECT count(value) FROM IDENTIFIER(:silver_schema || '.smard_hourly') WHERE category = 'price')
            = (SELECT count(price_eur_mwh) FROM energy.gold.fact_energy_hourly WHERE energy_source_key = 1), 'price hours differ from silver'),
  assert_true((SELECT count(*) FROM IDENTIFIER(:silver_schema || '.weather_hourly'))
            = (SELECT count(*) FROM energy.gold.fact_weather_hourly), 'weather row count differs from silver');
