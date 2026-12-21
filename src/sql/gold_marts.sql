-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Gold 2: answer tables
-- MAGIC
-- MAGIC Small ready-to-use tables built **only from the star schema** (run `gold_star_schema` first).
-- MAGIC The dashboard reads these, so its queries stay short.
-- MAGIC
-- MAGIC | Table | One row per | Use |
-- MAGIC |---|---|---|
-- MAGIC | `market_hourly` | hour | price, renewable share and average weather side by side |
-- MAGIC | `market_daily` | day | daily price, renewable share, hours with a negative price |
-- MAGIC | `price_by_renewable_band` | band of renewable share | does more renewable power mean a lower price? |
-- MAGIC | `price_by_weather_band` | band of wind or sunshine | does wind or sun mean a lower price? |

-- COMMAND ----------

SET TIME ZONE 'UTC';

-- COMMAND ----------

CREATE OR REPLACE TABLE energy.gold.market_hourly
COMMENT 'One row per hour: price, renewable share and weather averaged over the cities'
AS
WITH energy AS (   -- star join: fact + energy source dimension, back to one row per hour
  SELECT
    f.ts_utc, f.ts_berlin, f.date_key, f.hour_berlin,
    max(f.price_eur_mwh) AS price_eur_mwh,
    count(f.generation_mwh) = count(*) AS generation_complete,
    sum(f.generation_mwh) AS generation_mwh,
    sum(f.generation_mwh) FILTER (WHERE s.is_renewable) AS renewable_mwh,
    sum(f.generation_mwh) FILTER (WHERE s.source_group = 'Wind') AS wind_mwh,
    sum(f.generation_mwh) FILTER (WHERE s.source_group = 'Solar') AS solar_mwh
  FROM energy.gold.fact_energy_hourly f
  JOIN energy.gold.dim_energy_source s USING (energy_source_key)
  GROUP BY f.ts_utc, f.ts_berlin, f.date_key, f.hour_berlin
),
weather AS (
  SELECT ts_utc, avg(temperature_c) AS temperature_c, avg(wind_speed_kmh) AS wind_speed_kmh,
         avg(sunshine_min) AS sunshine_min, count(*) AS weather_cities
  FROM energy.gold.fact_weather_hourly
  GROUP BY ts_utc
),
joined AS (
  SELECT
    e.ts_utc, e.ts_berlin, d.date, d.day_name, d.is_weekend, e.hour_berlin,
    e.price_eur_mwh, e.generation_mwh, e.renewable_mwh, e.wind_mwh, e.solar_mwh,
    -- Only for hours where all 11 sources are published, otherwise the share would be wrong.
    CASE WHEN e.generation_complete THEN try_divide(e.renewable_mwh, e.generation_mwh) END AS renewable_share,
    w.temperature_c, w.wind_speed_kmh, w.sunshine_min, coalesce(w.weather_cities, 0) AS weather_cities
  FROM energy e
  JOIN energy.gold.dim_date d USING (date_key)
  LEFT JOIN weather w USING (ts_utc)
),
windowed AS (
  SELECT *,
    avg(price_eur_mwh) OVER last_7_days AS avg_7d,
    count(price_eur_mwh) OVER last_7_days AS hours_7d,
    rank() OVER (PARTITION BY date ORDER BY price_eur_mwh DESC NULLS LAST) AS rnk
  FROM joined
  WINDOW last_7_days AS (ORDER BY ts_utc RANGE BETWEEN INTERVAL 167 HOURS PRECEDING AND CURRENT ROW)
)
SELECT
  * EXCEPT (avg_7d, hours_7d, rnk),
  -- Needs at least 6 of the last 7 days (144 hours) with a price, otherwise left empty.
  CASE WHEN price_eur_mwh IS NOT NULL AND hours_7d >= 144 THEN avg_7d END AS price_7d_avg,
  CASE WHEN price_eur_mwh IS NOT NULL THEN rnk END AS price_rank_in_day,
  CASE WHEN renewable_share < 0.2 THEN 'Under 20%'
       WHEN renewable_share < 0.3 THEN '20-30%'
       WHEN renewable_share < 0.4 THEN '30-40%'
       WHEN renewable_share < 0.5 THEN '40-50%'
       WHEN renewable_share < 0.6 THEN '50-60%'
       WHEN renewable_share >= 0.6 THEN '60% and over' END AS renewable_band
FROM windowed;

-- COMMAND ----------

CREATE OR REPLACE TABLE energy.gold.market_daily
COMMENT 'One row per Berlin day'
AS
SELECT
  date, day_name, is_weekend,
  avg(price_eur_mwh) AS avg_price_eur_mwh,
  min(price_eur_mwh) AS min_price_eur_mwh,
  max(price_eur_mwh) AS max_price_eur_mwh,
  min(hour_berlin) FILTER (WHERE price_rank_in_day = 1) AS most_expensive_hour,
  count_if(price_eur_mwh < 0) AS negative_price_hours,
  count(price_eur_mwh) AS hours_with_price,
  try_divide(sum(renewable_mwh) FILTER (WHERE renewable_share IS NOT NULL),
             sum(generation_mwh) FILTER (WHERE renewable_share IS NOT NULL)) AS renewable_share,
  count(renewable_share) AS hours_with_generation,
  avg(wind_speed_kmh) AS avg_wind_speed_kmh,
  sum(sunshine_min) / 60 AS sunshine_hours,
  avg(temperature_c) AS avg_temperature_c
FROM energy.gold.market_hourly
GROUP BY date, day_name, is_weekend;

-- COMMAND ----------

CREATE OR REPLACE TABLE energy.gold.price_by_renewable_band
COMMENT 'Average price per band of renewable share'
AS
SELECT renewable_band, min(renewable_share) AS lowest_share, count(*) AS hours,
       avg(price_eur_mwh) AS avg_price_eur_mwh, median(price_eur_mwh) AS median_price_eur_mwh
FROM energy.gold.market_hourly
WHERE price_eur_mwh IS NOT NULL AND renewable_share IS NOT NULL
GROUP BY renewable_band;

-- COMMAND ----------

-- Sunshine only compares 10:00 to 14:59: at night there is no sun but prices are low too, which would hide the effect.
CREATE OR REPLACE TABLE energy.gold.price_by_weather_band
COMMENT 'Average price per band of wind speed (all hours) and sunshine (10:00-14:59 only)'
AS
SELECT 'Wind speed' AS factor,
       CASE WHEN wind_speed_kmh < 8 THEN 1 WHEN wind_speed_kmh < 12 THEN 2 WHEN wind_speed_kmh < 16 THEN 3 ELSE 4 END AS band_order,
       CASE WHEN wind_speed_kmh < 8 THEN 'Under 8 km/h' WHEN wind_speed_kmh < 12 THEN '8-12 km/h'
            WHEN wind_speed_kmh < 16 THEN '12-16 km/h' ELSE '16 km/h and over' END AS band,
       count(*) AS hours, avg(price_eur_mwh) AS avg_price_eur_mwh, avg(wind_speed_kmh) AS avg_wind_speed_kmh
FROM energy.gold.market_hourly
WHERE price_eur_mwh IS NOT NULL AND wind_speed_kmh IS NOT NULL
GROUP BY ALL
UNION ALL
SELECT 'Sunshine',
       CASE WHEN sunshine_min < 5 THEN 1 WHEN sunshine_min < 20 THEN 2 ELSE 3 END,
       CASE WHEN sunshine_min < 5 THEN 'Under 5 min/h' WHEN sunshine_min < 20 THEN '5-20 min/h' ELSE '20 min/h and over' END,
       count(*), avg(price_eur_mwh), avg(wind_speed_kmh)
FROM energy.gold.market_hourly
WHERE price_eur_mwh IS NOT NULL AND sunshine_min IS NOT NULL AND hour_berlin BETWEEN 10 AND 14
GROUP BY ALL;

-- COMMAND ----------

SELECT
  assert_true((SELECT count(*) = count(DISTINCT ts_utc) FROM energy.gold.market_hourly), 'duplicate hours in market_hourly'),
  assert_true((SELECT count(*) FROM energy.gold.market_hourly)
            = (SELECT count(DISTINCT ts_utc) FROM energy.gold.fact_energy_hourly), 'hours lost in market_hourly'),
  assert_true((SELECT count(*) FROM energy.gold.market_hourly WHERE renewable_share NOT BETWEEN 0 AND 1) = 0, 'renewable share outside 0 to 1');
