-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Privacy rules
-- MAGIC
-- MAGIC Three small functions decide what a person sees. Unity Catalog runs them on every query of the
-- MAGIC tables that use them, in every tool. The tables are linked to them in
-- MAGIC `src/gdpr/02_build_customer_tables.py`.
-- MAGIC
-- MAGIC | Group | Sees |
-- MAGIC |---|---|
-- MAGIC | `energy_pii_readers` | real names and full postal codes |
-- MAGIC | `energy_all_regions` | rows of every region |
-- MAGIC | `energy_region_south` (same pattern for `north`, `east`, `west`) | rows of that region only |
-- MAGIC
-- MAGIC Someone in none of the groups sees no customer rows at all: the safe answer is the default.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS energy.governance COMMENT 'Functions for column masks and row filters';

-- COMMAND ----------

CREATE OR REPLACE FUNCTION energy.governance.mask_name(full_name STRING)
RETURNS STRING
COMMENT 'Real name only for energy_pii_readers'
RETURN CASE WHEN is_account_group_member('energy_pii_readers') THEN full_name ELSE '*** hidden ***' END;

-- COMMAND ----------

CREATE OR REPLACE FUNCTION energy.governance.mask_postal_code(postal_code STRING)
RETURNS STRING
COMMENT 'Full postal code only for energy_pii_readers, others see the first 2 digits'
RETURN CASE WHEN is_account_group_member('energy_pii_readers') THEN postal_code ELSE concat(left(postal_code, 2), 'xxx') END;

-- COMMAND ----------

CREATE OR REPLACE FUNCTION energy.governance.region_filter(region STRING)
RETURNS BOOLEAN
COMMENT 'All rows for energy_all_regions, otherwise only regions whose energy_region_... group the person is in'
RETURN is_account_group_member('energy_all_regions') OR is_account_group_member(concat('energy_region_', region));
