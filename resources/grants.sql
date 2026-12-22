-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Who may read what
-- MAGIC
-- MAGIC The group `analysts` may read gold and nothing else. Bronze has the raw emails and silver the real
-- MAGIC names, so neither gets a grant. In Unity Catalog, no grant means no access.
-- MAGIC
-- MAGIC A grant opens the table; the mask and row filter then decide what is visible inside it.

-- COMMAND ----------

GRANT USE CATALOG ON CATALOG energy TO `analysts`;

-- COMMAND ----------

GRANT USE SCHEMA ON SCHEMA energy.gold TO `analysts`;

-- COMMAND ----------

GRANT SELECT ON SCHEMA energy.gold TO `analysts`;

-- COMMAND ----------

SHOW GRANTS `analysts` ON SCHEMA energy.gold;
