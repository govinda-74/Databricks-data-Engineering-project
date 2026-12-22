# Databricks notebook source
# MAGIC %md
# MAGIC # GDPR 2: hide the emails and keep the history
# MAGIC
# MAGIC 1. **Silver:** every email becomes a salted SHA-256 hash. The real email stays in bronze only.
# MAGIC 2. **Gold `dim_customer`:** one row per *version* of a customer (SCD Type 2). When a tariff
# MAGIC    changes, the old row gets an end date and a new row starts, so the past is not overwritten.
# MAGIC 3. **Gold `fact_consumption_daily`:** each day points to the customer version valid on that day.
# MAGIC
# MAGIC The mask and the row filter are part of `CREATE TABLE`, so the tables are never unprotected.
# MAGIC Run `resources/masks.sql` first, because it creates the rules used here.

# COMMAND ----------

import os
import sys

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
sys.path.insert(0, os.path.dirname("/Workspace" + notebook_path.removeprefix("/Workspace")))

from gdpr_functions import TRACKED_COLUMNS, pseudonymise_email, scd2_changes
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Safety check
# MAGIC The mask and filter apply to **everyone**, also to the person running this notebook. Without full
# MAGIC access, the MERGE below would compare real names with masked ones, see "changes" everywhere and
# MAGIC write a false history. So stop early instead.

# COMMAND ----------

access = spark.sql("""
    SELECT is_account_group_member('energy_pii_readers') AS names, is_account_group_member('energy_all_regions') AS regions
""").first()
if not (access.names and access.regions):
    raise PermissionError("Whoever runs this must be in the groups energy_pii_readers and energy_all_regions.")

# COMMAND ----------

# secret() is read by the engine, so the salt is never in the code, the output or the tables.
salt = F.expr("secret('energy-gdpr', 'email_salt')")

(
    pseudonymise_email(spark.table("energy.bronze.customers_raw"), salt)
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("energy.silver.customers")
)
spark.sql("COMMENT ON TABLE energy.silver.customers IS 'FAKE customers per monthly snapshot, email replaced by a salted hash'")

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS energy.gold.dim_customer (
  customer_key BIGINT GENERATED ALWAYS AS IDENTITY COMMENT 'One number per customer version',
  customer_id STRING NOT NULL COMMENT 'Stays the same across versions',
  full_name STRING MASK energy.governance.mask_name COMMENT 'Masked unless in energy_pii_readers',
  email_hash STRING COMMENT 'Salted SHA-256 of the email',
  postal_code STRING MASK energy.governance.mask_postal_code COMMENT 'First 2 digits unless in energy_pii_readers',
  city STRING, state STRING, region STRING, tariff STRING,
  valid_from DATE NOT NULL,
  valid_to DATE COMMENT 'First day this version no longer applies, empty for the current one',
  is_current BOOLEAN NOT NULL,
  CONSTRAINT dim_customer_pk PRIMARY KEY (customer_key)
)
COMMENT 'FAKE customers with history (SCD Type 2)'
WITH ROW FILTER energy.governance.region_filter ON (region)
""")

# COMMAND ----------

# Apply the snapshots in date order, skipping the ones already in the history.
last = spark.table("energy.gold.dim_customer").agg(F.max("valid_from")).first()[0]
silver = spark.table("energy.silver.customers")
dates = [r[0] for r in silver.select("snapshot_date").distinct().orderBy("snapshot_date").collect()]
columns = ["customer_id", *TRACKED_COLUMNS]

for day in [d for d in dates if last is None or d > last]:
    current = spark.table("energy.gold.dim_customer").where("is_current")
    scd2_changes(current, silver.where(F.col("snapshot_date") == F.lit(day))).createOrReplaceTempView("changes")
    spark.sql(f"""
        MERGE INTO energy.gold.dim_customer AS t
        USING changes AS s
        ON t.customer_id = s.merge_key AND t.is_current
        WHEN MATCHED THEN UPDATE SET valid_to = s.snapshot_date, is_current = false
        WHEN NOT MATCHED THEN
          INSERT ({", ".join(columns)}, valid_from, valid_to, is_current)
          VALUES ({", ".join("s." + c for c in columns)}, s.snapshot_date, NULL, true)
    """)
    print("applied snapshot", day)

# COMMAND ----------

spark.sql("""
CREATE TABLE IF NOT EXISTS energy.gold.fact_consumption_daily (
  customer_key BIGINT NOT NULL COMMENT 'The customer version valid on this day',
  date_key INT NOT NULL,
  region STRING COMMENT 'Needed here because the row filter uses it',
  consumption_kwh DOUBLE,
  readings INT COMMENT '24 on a normal day, 25 when the clocks go back'
)
COMMENT 'FAKE smart meter use per customer and day (German time)'
WITH ROW FILTER energy.governance.region_filter ON (region)
""")
spark.sql("""
INSERT OVERWRITE energy.gold.fact_consumption_daily
WITH daily AS (
  SELECT customer_id, to_date(from_utc_timestamp(ts_utc, 'Europe/Berlin')) AS day,
         sum(consumption_kwh) AS kwh, count(*) AS readings
  FROM energy.bronze.meter_readings_raw
  GROUP BY ALL
)
SELECT c.customer_key, CAST(date_format(d.day, 'yyyyMMdd') AS INT), c.region, round(d.kwh, 3), CAST(d.readings AS INT)
FROM daily d
JOIN energy.gold.dim_customer c
  ON c.customer_id = d.customer_id AND d.day >= c.valid_from AND (c.valid_to IS NULL OR d.day < c.valid_to)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks: the run fails if one of these finds a problem

# COMMAND ----------

checks = {
    "customers without exactly one current version": """
        SELECT count(*) FROM (SELECT customer_id FROM energy.gold.dim_customer
                              GROUP BY customer_id HAVING count_if(is_current) <> 1)""",
    "versions that overlap or leave a gap": """
        SELECT count(*) FROM (SELECT valid_to, lead(valid_from) OVER (PARTITION BY customer_id ORDER BY valid_from) AS nxt
                              FROM energy.gold.dim_customer) WHERE NOT (valid_to <=> nxt)""",
    "current versions that differ from the newest snapshot": f"""
        SELECT count(*) FROM (
          (SELECT {", ".join(columns)} FROM energy.silver.customers
           WHERE snapshot_date = (SELECT max(snapshot_date) FROM energy.silver.customers))
          EXCEPT (SELECT {", ".join(columns)} FROM energy.gold.dim_customer WHERE is_current))""",
    "meter days lost or doubled in the fact table": """
        SELECT abs((SELECT count(DISTINCT customer_id, to_date(from_utc_timestamp(ts_utc, 'Europe/Berlin')))
                    FROM energy.bronze.meter_readings_raw)
                 - (SELECT count(*) FROM energy.gold.fact_consumption_daily))""",
    "emails still readable in silver": """
        SELECT count(*) FROM energy.silver.customers WHERE email_hash NOT RLIKE '^[0-9a-f]{64}$'""",
}
problems = {name: n for name, sql in checks.items() if (n := spark.sql(sql).first()[0])}
if problems:
    raise AssertionError(problems)
summary = spark.sql("""
    SELECT count(*) AS versions, count(DISTINCT customer_id) AS customers, count_if(NOT is_current) AS closed
    FROM energy.gold.dim_customer""").first().asDict()
dbutils.notebook.exit(str(summary))
