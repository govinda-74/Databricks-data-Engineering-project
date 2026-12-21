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
# MAGIC | `energy.silver.energy_hourly` | hour (price plus one column per energy source) | `energy.silver.smard_hourly` |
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
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

CATALOG = "energy"
BRONZE_SMARD = f"{CATALOG}.bronze.smard_raw"
BRONZE_WEATHER = f"{CATALOG}.bronze.weather_raw"
SILVER_SMARD = f"{CATALOG}.silver.smard_hourly"
SILVER_WEATHER = f"{CATALOG}.silver.weather_hourly"
SILVER_ENERGY = f"{CATALOG}.silver.energy_hourly"

LOCAL_TZ = "Europe/Berlin"

# Work in UTC so no timestamp is shifted by the session's own time zone.
spark.conf.set("spark.sql.session.timeZone", "UTC")

# SMARD series name (the landing folder name) -> what it measures.
PRICE_SERIES = "price_day_ahead"
RENEWABLE_SOURCES = ["solar", "wind_onshore", "wind_offshore", "biomass", "hydro", "other_renewable"]
CONVENTIONAL_SOURCES = ["lignite", "hard_coal", "natural_gas", "pumped_storage", "other_conventional"]
GENERATION_SOURCES = RENEWABLE_SOURCES + CONVENTIONAL_SOURCES

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformation functions
# MAGIC Plain functions (DataFrame in, DataFrame out) so they can be unit-tested with small DataFrames.

# COMMAND ----------


def add_time_columns(df: DataFrame, utc_col: str = "ts_utc") -> DataFrame:
    """Add Berlin wall-clock time, its UTC offset (DST-aware), and the Berlin date and hour."""
    berlin = F.from_utc_timestamp(F.col(utc_col), LOCAL_TZ)
    return (
        df.withColumn("ts_berlin", berlin.cast("timestamp_ntz"))
        .withColumn(
            "utc_offset_hours",
            ((F.unix_timestamp(berlin) - F.unix_timestamp(F.col(utc_col))) / 3600).cast("int"),
        )
        .withColumn("date_berlin", F.to_date(berlin))
        .withColumn("hour_berlin", F.hour(berlin))
    )


def keep_latest(df: DataFrame, keys: list[str], order_cols: list) -> DataFrame:
    """Keep one row per key: the first one when sorted by order_cols (put newest first)."""
    w = Window.partitionBy(*keys).orderBy(*order_cols)
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def flatten_smard(bronze: DataFrame) -> DataFrame:
    """One bronze row per weekly file -> one row per series and hour, nulls dropped, deduplicated."""
    points = (
        bronze.withColumn("series_name", F.element_at(F.split("_source_file", "/"), -2))
        .withColumn("file_created_ms", F.col("meta_data.created").cast("long"))
        .select(
            "series_name",
            "file_created_ms",
            "_source_file",
            "_ingested_at",
            F.explode("series").alias("point"),
        )
        .select(
            "series_name",
            "file_created_ms",
            "_source_file",
            "_ingested_at",
            F.timestamp_millis(F.col("point")[0].cast("long")).alias("ts_utc"),
            F.col("point")[1].cast("double").alias("value"),
        )
        # Hours SMARD has not published yet come as null: skip them.
        .filter(F.col("ts_utc").isNotNull() & F.col("value").isNotNull())
    )
    points = (
        points.withColumn(
            "category", F.when(F.col("series_name") == PRICE_SERIES, "price").otherwise("generation")
        )
        .withColumn(
            "unit", F.when(F.col("series_name") == PRICE_SERIES, "EUR/MWh").otherwise("MWh")
        )
        .withColumn(
            "is_renewable",
            F.when(F.col("series_name").isin(RENEWABLE_SOURCES), True)
            .when(F.col("series_name").isin(CONVENTIONAL_SOURCES), False),
        )
    )
    # The same hour can come from an older and a newer download of the same week: keep the newest.
    latest = keep_latest(
        points,
        ["series_name", "ts_utc"],
        [F.col("file_created_ms").desc_nulls_last(), F.col("_ingested_at").desc()],
    )
    return add_time_columns(latest).select(
        "series_name",
        "category",
        "is_renewable",
        "ts_utc",
        "ts_berlin",
        "utc_offset_hours",
        "date_berlin",
        "hour_berlin",
        "value",
        "unit",
        "_source_file",
        "_ingested_at",
    )


WEATHER_MEASURES = [
    "temperature",  # degrees C
    "wind_speed",  # km/h
    "wind_gust_speed",  # km/h
    "wind_direction",  # degrees
    "cloud_cover",  # percent
    "sunshine",  # minutes of sunshine in the hour
    "solar",  # solar radiation, kWh/m2 in the hour
    "precipitation",  # mm
    "relative_humidity",  # percent
    "pressure_msl",  # hPa
]


def flatten_weather(bronze: DataFrame) -> DataFrame:
    """One bronze row per city-day file -> one row per city and hour, deduplicated."""
    rows = (
        bronze.withColumn("city", F.element_at(F.split("_source_file", "/"), -2))
        # File name is the day it was requested for, e.g. .../berlin/2026-11-22.json
        .withColumn(
            "file_date",
            F.to_date(F.regexp_extract("_source_file", r"(\d{4}-\d{2}-\d{2})\.json$", 1)),
        )
        .select("city", "file_date", "_source_file", "_ingested_at", F.explode("weather").alias("w"))
        .select(
            "city",
            "file_date",
            "_source_file",
            "_ingested_at",
            F.to_timestamp("w.timestamp").alias("ts_utc"),  # "2026-11-22T00:00:00+00:00"
            F.col("w.source_id").alias("station_id"),
            *[F.col(f"w.{m}").cast("double").alias(m) for m in WEATHER_MEASURES],
            F.col("w.condition").alias("condition"),
        )
        .filter(F.col("ts_utc").isNotNull())
        # A row where the station reported nothing at all is not useful.
        .filter(F.coalesce(*[F.col(m) for m in WEATHER_MEASURES]).isNotNull())
    )
    # Each day's file also contains the next day's 00:00 UTC. Prefer the copy from the file
    # of that same day, then the newest load.
    own_day_first = F.when(F.to_date("ts_utc") == F.col("file_date"), 0).otherwise(1)
    latest = keep_latest(
        rows, ["city", "ts_utc"], [own_day_first, F.col("_ingested_at").desc()]
    ).drop("file_date")
    return add_time_columns(latest).select(
        "city",
        "ts_utc",
        "ts_berlin",
        "utc_offset_hours",
        "date_berlin",
        "hour_berlin",
        "station_id",
        *WEATHER_MEASURES,
        "condition",
        "_source_file",
        "_ingested_at",
    )


def pivot_energy(smard_hourly: DataFrame) -> DataFrame:
    """Long SMARD rows -> one row per hour: price plus one generation column per source."""
    series = [PRICE_SERIES] + GENERATION_SOURCES
    wide = (
        smard_hourly.groupBy("ts_utc", "ts_berlin", "utc_offset_hours", "date_berlin", "hour_berlin")
        .pivot("series_name", series)
        .agg(F.first("value"))
        .withColumnRenamed(PRICE_SERIES, "price_eur_mwh")
    )
    for s in GENERATION_SOURCES:
        wide = wide.withColumnRenamed(s, f"{s}_mwh")
    renewable = sum(F.coalesce(F.col(f"{s}_mwh"), F.lit(0.0)) for s in RENEWABLE_SOURCES)
    total = sum(F.coalesce(F.col(f"{s}_mwh"), F.lit(0.0)) for s in GENERATION_SOURCES)
    published = sum(F.col(f"{s}_mwh").isNotNull().cast("int") for s in GENERATION_SOURCES)
    return (
        wide.withColumn("renewable_mwh", renewable)
        .withColumn("total_generation_mwh", total)
        .withColumn(
            "renewable_share",
            F.when(F.col("total_generation_mwh") > 0, F.col("renewable_mwh") / F.col("total_generation_mwh")),
        )
        # True when every generation source has a value for this hour.
        .withColumn("is_complete", published == len(GENERATION_SOURCES))
    )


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

# energy_hourly is a reshaped view of smard_hourly, so it is rebuilt in full each run (small and fast).
pivot_energy(spark.table(SILVER_SMARD)).withColumn("_updated_at", F.current_timestamp()).write.format(
    "delta"
).mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_ENERGY)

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
}
print(checks)
assert checks["smard_duplicate_keys"] == 0 and checks["weather_duplicate_keys"] == 0, "duplicate hours in silver"
dbutils.notebook.exit(json.dumps(checks))
