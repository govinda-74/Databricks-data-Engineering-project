-- =============================================================
-- Step 1: Unity Catalog setup for the energy pipeline
-- Creates: catalog `energy`, schemas bronze / silver / gold,
--          and a managed volume energy.bronze.landing for raw files.
-- Safe to re-run: every statement uses IF NOT EXISTS.
--
-- Run it in the Databricks SQL editor, or from the CLI, one statement at a time:
--   databricks experimental aitools tools query --profile free-edition "<statement>"
--
-- Free Edition note: the workspace uses Databricks-managed "default storage",
-- so no MANAGED LOCATION / storage credential is needed.
-- =============================================================

-- 1. The catalog: top-level container for everything in this project
CREATE CATALOG IF NOT EXISTS energy
  COMMENT 'Energy data engineering project (medallion architecture)';

-- 2. The medallion layers
CREATE SCHEMA IF NOT EXISTS energy.bronze
  COMMENT 'Raw data, ingested as-is from source files';

CREATE SCHEMA IF NOT EXISTS energy.silver
  COMMENT 'Cleaned, validated and conformed data';

CREATE SCHEMA IF NOT EXISTS energy.gold
  COMMENT 'Business-level aggregates ready for reporting';

-- 3. Landing zone for raw files (CSV/JSON uploads) before they become bronze tables.
--    Files will live under /Volumes/energy/bronze/landing/
CREATE VOLUME IF NOT EXISTS energy.bronze.landing
  COMMENT 'Landing zone for raw source files';

-- 4. Auto Loader bookkeeping (checkpoints and inferred schemas), kept apart from raw data
CREATE VOLUME IF NOT EXISTS energy.bronze.checkpoints
  COMMENT 'Auto Loader checkpoints and schema locations for bronze ingestion';

-- 5. Verify
SHOW SCHEMAS IN energy;
SHOW VOLUMES IN energy.bronze;
