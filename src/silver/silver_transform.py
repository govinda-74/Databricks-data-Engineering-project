# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: clean hourly tables
# MAGIC
# MAGIC Turns the raw bronze tables (one row per downloaded file) into clean tables with
# MAGIC **one row per hour**:
# MAGIC
# MAGIC | Silver table | One row per | Built from |
# MAGIC |---|---|---|
# MAGIC | `energy.silver.smard_hourly` | series and hour (long format) | `energy.bronze.smard_raw` |
# MAGIC | `energy.silver.weather_hourly` | city and hour | `energy.bronze.weather_raw` |
# MAGIC | `energy.silver.energy_hourly` | hour (price, one column per energy source, weather averaged across cities) | `smard_hourly` + `weather_hourly` |
# MAGIC
# MAGIC What happens on the way:
# MAGIC
# MAGIC 1. **Explode**: each bronze row holds a whole week (SMARD) or day (weather) as an array.
# MAGIC    We turn every array element into its own row.
# MAGIC 2. **Timestamps**: every hour gets `ts_utc` (the true moment, never ambiguous) and
# MAGIC    `ts_berlin` (German wall-clock time). On the last Sunday of October, Berlin goes
# MAGIC    through 02:00-03:00 twice; `ts_utc` and `utc_offset_hours` (2 in summer, 1 in winter)
# MAGIC    keep those two hours apart.
# MAGIC 3. **Drop nulls**: SMARD lists hours it has not published yet with a null value; we skip them.
# MAGIC 4. **Dedup with MERGE**: the newest SMARD week is downloaded again every day (it fills up
# MAGIC    over the week), and each Bright Sky day repeats the next day's midnight. We keep the
# MAGIC    newest copy of every hour and `MERGE` it into silver: new hours are inserted, changed
# MAGIC    values are updated, unchanged hours are left alone. Running the notebook twice is safe.

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# The transformation functions live in silver_functions.py next to this notebook,
# so pytest can test them too (see tests/test_silver_functions.py).
from silver_functions import average_weather, flatten_smard, flatten_weather, join_weather, pivot_energy

CATALOG = "energy"
BRONZE_SMARD = f"{CATALOG}.bronze.smard_raw"
BRONZE_WEATHER = f"{CATALOG}.bronze.weather_raw"
SILVER_SMARD = f"{CATALOG}.silver.smard_hourly"
SILVER_WEATHER = f"{CATALOG}.silver.weather_hourly"
SILVER_ENERGY = f"{CATALOG}.silver.energy_hourly"

# Work in UTC so no timestamp is shifted by the session's own time zone.
spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# MAGIC %md
# MAGIC ## MERGE helpers

# COMMAND ----------


def merge_into(df: DataFrame, table: str, keys: list[str]) -> None:
    """Upsert df into a Delta table: insert new keys, update rows whose values changed."""
    df = df.withColumn("_updated_at", F.current_timestamp())
    if not spark.catalog.tableExists(table):
        df.write.format("delta").saveAsTable(table)
        print(f"{table}: created with {df.count()} rows")
        return
    value_cols = [c for c in df.columns if c not in keys and not c.startswith("_")]
    changed = " OR ".join(f"NOT (t.`{c}` <=> s.`{c}`)" for c in value_cols)
    on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
    (
        DeltaTable.forName(spark, table)
        .alias("t")
        .merge(df.alias("s"), on)
        .whenMatchedUpdateAll(condition=changed)
        .whenNotMatchedInsertAll()
        .execute()
    )
    m = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").select("operationMetrics").first()[0]
    print(
        f"{table}: merged, inserted {m.get('numTargetRowsInserted')}, "
        f"updated {m.get('numTargetRowsUpdated')}"
    )


def new_bronze_rows(bronze_table: str, silver_table: str) -> DataFrame:
    """Bronze rows loaded after the newest row already in silver (everything on the first run)."""
    bronze = spark.table(bronze_table)
    if not spark.catalog.tableExists(silver_table):
        return bronze
    last = spark.table(silver_table).agg(F.max("_ingested_at")).first()[0]
    return bronze if last is None else bronze.filter(F.col("_ingested_at") > F.lit(last))


# COMMAND ----------

# MAGIC %md
# MAGIC ## Run

# COMMAND ----------

merge_into(flatten_smard(new_bronze_rows(BRONZE_SMARD, SILVER_SMARD)), SILVER_SMARD, ["series_name", "ts_utc"])
merge_into(flatten_weather(new_bronze_rows(BRONZE_WEATHER, SILVER_WEATHER)), SILVER_WEATHER, ["city", "ts_utc"])

# energy_hourly = SMARD turned sideways (one row per hour) plus the weather averaged across
# the cities. It is rebuilt in full each run from the two silver tables (small and fast).
energy = join_weather(pivot_energy(spark.table(SILVER_SMARD)), average_weather(spark.table(SILVER_WEATHER)))
(
    energy.withColumn("_updated_at", F.current_timestamp())
    .write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(SILVER_ENERGY)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks

# COMMAND ----------

import json

checks = {
    "smard_hourly_rows": spark.table(SILVER_SMARD).count(),
    "smard_duplicate_keys": spark.table(SILVER_SMARD).groupBy("series_name", "ts_utc").count().filter("count > 1").count(),
    "weather_hourly_rows": spark.table(SILVER_WEATHER).count(),
    "weather_duplicate_keys": spark.table(SILVER_WEATHER).groupBy("city", "ts_utc").count().filter("count > 1").count(),
    "energy_hourly_rows": spark.table(SILVER_ENERGY).count(),
    "energy_hours_with_weather": spark.table(SILVER_ENERGY).filter("weather_cities > 0").count(),
}
print(checks)
assert checks["smard_duplicate_keys"] == 0 and checks["weather_duplicate_keys"] == 0, "duplicate hours in silver"
dbutils.notebook.exit(json.dumps(checks))
