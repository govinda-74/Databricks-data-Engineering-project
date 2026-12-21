"""Silver transformation functions: DataFrame in, DataFrame out.

Kept in a plain Python file (not a notebook) so the silver notebook can import it on
Databricks and pytest can import it in tests. Nothing here reads or writes tables.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

LOCAL_TZ = "Europe/Berlin"

# SMARD series name (the landing folder name) -> what it measures.
PRICE_SERIES = "price_day_ahead"
RENEWABLE_SOURCES = ["solar", "wind_onshore", "wind_offshore", "biomass", "hydro", "other_renewable"]
CONVENTIONAL_SOURCES = ["lignite", "hard_coal", "natural_gas", "pumped_storage", "other_conventional"]
GENERATION_SOURCES = RENEWABLE_SOURCES + CONVENTIONAL_SOURCES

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


def add_time_columns(df: DataFrame, utc_col: str = "ts_utc") -> DataFrame:
    """Add Berlin wall-clock time, its UTC offset (DST-aware), and the Berlin date and hour.

    Expects the Spark session time zone to be UTC.
    """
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


SMARD_COLUMNS = [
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
]


def smard_points(bronze: DataFrame, drop_nulls: bool = True) -> DataFrame:
    """Step 1 for SMARD, row by row: one bronze row per weekly file -> one row per series and hour.

    No deduplication yet, so this also works on a stream (the Lakeflow pipeline uses it).
    Keeps `file_created_ms`, SMARD's own "file made at" time, to pick the newest copy later.
    With drop_nulls=False, unpublished hours stay in (the pipeline drops them with an
    expectation instead, so the drop shows up in its data quality metrics).
    """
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
    )
    if drop_nulls:
        # Hours SMARD has not published yet come as null: skip them.
        points = points.filter(F.col("ts_utc").isNotNull() & F.col("value").isNotNull())
    points = (
        points.withColumn(
            "category", F.when(F.col("series_name") == PRICE_SERIES, "price").otherwise("generation")
        )
        .withColumn("unit", F.when(F.col("series_name") == PRICE_SERIES, "EUR/MWh").otherwise("MWh"))
        .withColumn(
            "is_renewable",
            F.when(F.col("series_name").isin(RENEWABLE_SOURCES), True).when(
                F.col("series_name").isin(CONVENTIONAL_SOURCES), False
            ),
        )
    )
    return add_time_columns(points).select(*SMARD_COLUMNS, "file_created_ms")


def flatten_smard(bronze: DataFrame) -> DataFrame:
    """One bronze row per weekly file -> one row per series and hour, nulls dropped, deduplicated."""
    # The same hour can come from an older and a newer download of the same week: keep the newest.
    latest = keep_latest(
        smard_points(bronze),
        ["series_name", "ts_utc"],
        [F.col("file_created_ms").desc_nulls_last(), F.col("_ingested_at").desc()],
    )
    return latest.select(*SMARD_COLUMNS)


WEATHER_COLUMNS = [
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
]

# SQL text for "the station reported at least one measure"; the pipeline uses it as an expectation.
HAS_ANY_MEASURE = "coalesce(" + ", ".join(WEATHER_MEASURES) + ") IS NOT NULL"


def weather_rows(bronze: DataFrame, drop_empty: bool = True) -> DataFrame:
    """Step 1 for weather, row by row: one bronze row per city-day file -> one row per city and hour.

    No deduplication yet, so this also works on a stream. Adds `is_own_day` (1 when the hour
    belongs to the day the file was downloaded for, 0 for the repeated next-day midnight).
    """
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
        .withColumn("is_own_day", (F.to_date("ts_utc") == F.col("file_date")).cast("int"))
    )
    if drop_empty:
        # No timestamp, or a station that reported nothing at all: not useful.
        rows = rows.filter(F.col("ts_utc").isNotNull()).filter(F.expr(HAS_ANY_MEASURE))
    return add_time_columns(rows).select(*WEATHER_COLUMNS, "is_own_day")


def flatten_weather(bronze: DataFrame) -> DataFrame:
    """One bronze row per city-day file -> one row per city and hour, deduplicated."""
    # Each day's file also contains the next day's 00:00 UTC. Prefer the copy from the file
    # of that same day, then the newest load.
    latest = keep_latest(
        weather_rows(bronze),
        ["city", "ts_utc"],
        [F.col("is_own_day").desc(), F.col("_ingested_at").desc()],
    )
    return latest.select(*WEATHER_COLUMNS)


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
            F.when(
                F.col("total_generation_mwh") > 0,
                F.col("renewable_mwh") / F.col("total_generation_mwh"),
            ),
        )
        # True when every generation source has a value for this hour.
        .withColumn("is_complete", published == len(GENERATION_SOURCES))
    )


# Weather measures averaged across the cities, and their names in energy_hourly (with units).
WEATHER_AVERAGES = {
    "temperature": "avg_temperature_c",
    "wind_speed": "avg_wind_speed_kmh",
    "cloud_cover": "avg_cloud_cover_pct",
    "sunshine": "avg_sunshine_min",
    "solar": "avg_solar_kwh_m2",
    "precipitation": "avg_precipitation_mm",
}


def average_weather(weather_hourly: DataFrame) -> DataFrame:
    """One row per hour: each weather measure averaged across the cities that reported it.

    `avg` skips missing values, so a city with no wind reading does not pull the average down.
    `weather_cities` says how many cities sent any weather for that hour.
    """
    return weather_hourly.groupBy("ts_utc").agg(
        *[F.avg(src).alias(dst) for src, dst in WEATHER_AVERAGES.items()],
        F.countDistinct("city").alias("weather_cities"),
    )


def join_weather(energy_hourly: DataFrame, weather_avg: DataFrame) -> DataFrame:
    """Add the averaged weather to each energy hour, matched on the exact UTC hour.

    A left join keeps every energy hour; hours without weather get nulls and weather_cities 0.
    """
    return energy_hourly.join(weather_avg, on="ts_utc", how="left").withColumn(
        "weather_cities", F.coalesce(F.col("weather_cities"), F.lit(0))
    )
