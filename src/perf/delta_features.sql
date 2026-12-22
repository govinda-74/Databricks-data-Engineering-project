-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Delta features: time travel and schema evolution
-- MAGIC
-- MAGIC Real tables are only read here. Changes are made to a practice copy in `energy.lab`,
-- MAGIC which the last cell removes. Explanation: `docs/performance.md`.

-- COMMAND ----------

-- Time travel: the table before and after the 2-year backfill. Old versions can be read for about a week.
SELECT 'version 3, sample data' AS state, count(*) AS row_count, min(ts_utc) AS first_hour
FROM energy.gold.fact_energy_hourly VERSION AS OF 3
UNION ALL
SELECT 'today', count(*), min(ts_utc) FROM energy.gold.fact_energy_hourly;

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS energy.lab COMMENT 'Practice tables for docs/performance.md, safe to drop';

-- COMMAND ----------

CREATE OR REPLACE TABLE energy.lab.delta_demo AS
SELECT ts_utc, energy_source_key, generation_mwh FROM energy.gold.fact_energy_hourly WHERE energy_source_key = 1;

-- COMMAND ----------

-- Schema evolution: these rows have a column (loaded_by) that the table does not know yet.
-- Delta adds it, and all older rows show NULL there.
INSERT WITH SCHEMA EVOLUTION INTO energy.lab.delta_demo BY NAME
SELECT ts_utc, 7 AS energy_source_key, generation_mwh, 'demo' AS loaded_by
FROM energy.gold.fact_energy_hourly WHERE energy_source_key = 7 LIMIT 100;

-- COMMAND ----------

SELECT energy_source_key, count(*) AS row_count, count(loaded_by) AS rows_with_new_column
FROM energy.lab.delta_demo GROUP BY energy_source_key ORDER BY energy_source_key;

-- COMMAND ----------

-- A mistake, and the way back: delete everything, then restore the version before it.
DELETE FROM energy.lab.delta_demo;

-- COMMAND ----------

RESTORE TABLE energy.lab.delta_demo TO VERSION AS OF 1;

-- COMMAND ----------

SELECT count(*) AS rows_after_restore FROM energy.lab.delta_demo;

-- COMMAND ----------

DROP TABLE energy.lab.delta_demo;
