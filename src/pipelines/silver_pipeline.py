"""Silver layer as a Lakeflow Spark Declarative Pipeline.

Same result as the silver notebook (src/silver/silver_transform.py), written the declarative way:
we only *declare* what each table should contain, and the pipeline works out the order,
reads only new bronze rows, keeps one row per key, and records data quality metrics.

    bronze.smard_raw   --> smard_points (view)   --AUTO CDC-->  smard_hourly   --\
                                                                                   +--> energy_hourly
    bronze.weather_raw --> weather_points (view) --AUTO CDC-->  weather_hourly --/
                                                                  energy_hourly --> dq_duplicate_hours (check)

The transformation logic is shared with the notebook: it lives in src/silver/silver_functions.py
(the pipeline's root_path, so it can be imported) and is covered by the pytest tests.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from silver_functions import (
    HAS_ANY_MEASURE,
    average_weather,
    join_weather,
    pivot_energy,
    smard_points,
    weather_rows,
)

BRONZE_SMARD = "energy.bronze.smard_raw"
BRONZE_WEATHER = "energy.bronze.weather_raw"

# ts_berlin is a TIMESTAMP_NTZ (wall-clock time without a zone); Delta needs this feature switched on.
TABLE_PROPERTIES = {"delta.feature.timestampNtz": "supported"}


# ------------------------------------------------------------------ SMARD


@dp.temporary_view(comment="Every SMARD value from new bronze files, one row per series and hour.")
@dp.expect_or_drop("timestamp_present", "ts_utc IS NOT NULL")
@dp.expect_or_drop("value_published", "value IS NOT NULL")  # unpublished hours are dropped here
# Warn-only checks skip empty values: those are already counted by value_published.
@dp.expect("price_in_range", "value IS NULL OR category <> 'price' OR value BETWEEN -500 AND 1000")
@dp.expect("generation_not_negative", "value IS NULL OR category <> 'generation' OR value >= 0")
def smard_points_view():
    # readStream: each run only sees bronze rows that arrived since the last run.
    return smard_points(spark.readStream.table(BRONZE_SMARD), drop_nulls=False)


dp.create_streaming_table(
    name="smard_hourly",
    comment="One row per SMARD series and hour: day-ahead price (EUR/MWh) or generation (MWh).",
    table_properties=TABLE_PROPERTIES,
)

# AUTO CDC = the pipeline's built-in MERGE: insert new keys, update existing ones.
# When the same hour arrives twice, the copy with the higher sequence wins:
# first the newer SMARD file, then the later load.
dp.create_auto_cdc_flow(
    target="smard_hourly",
    source="smard_points_view",
    keys=["series_name", "ts_utc"],
    sequence_by=F.struct("file_created_ms", "_ingested_at"),
    except_column_list=["file_created_ms"],
)


# ------------------------------------------------------------------ weather


@dp.temporary_view(comment="Every hourly weather record from new bronze files, one row per city and hour.")
@dp.expect_or_drop("timestamp_present", "ts_utc IS NOT NULL")
@dp.expect_or_drop("any_measure_present", HAS_ANY_MEASURE)
@dp.expect("temperature_plausible", "temperature IS NULL OR temperature BETWEEN -40 AND 45")
def weather_points_view():
    return weather_rows(spark.readStream.table(BRONZE_WEATHER), drop_empty=False)


dp.create_streaming_table(
    name="weather_hourly",
    comment="One row per city and hour: temperature, wind, clouds, sunshine, solar radiation, rain.",
    table_properties=TABLE_PROPERTIES,
)

# Each day's file repeats the next day's 00:00. The copy from that day's own file wins
# (is_own_day = 1 sorts higher), then the later load.
dp.create_auto_cdc_flow(
    target="weather_hourly",
    source="weather_points_view",
    keys=["city", "ts_utc"],
    sequence_by=F.struct("is_own_day", "_ingested_at"),
    except_column_list=["is_own_day"],
)


# ------------------------------------------------------------------ energy_hourly


@dp.materialized_view(
    comment="One row per hour for Germany: price, generation per source, renewable share, average weather.",
    table_properties=TABLE_PROPERTIES,
)
@dp.expect("renewable_share_valid", "renewable_share IS NULL OR renewable_share BETWEEN 0 AND 1")
def energy_hourly():
    # Batch reads: a materialized view is recomputed from the two silver tables.
    return join_weather(
        pivot_energy(spark.read.table("smard_hourly")),
        average_weather(spark.read.table("weather_hourly")),
    )


@dp.materialized_view(private=True, comment="Data quality check: hours that appear more than once.")
@dp.expect_or_fail("no_duplicate_hours", "duplicate_hours = 0")
def dq_duplicate_hours():
    return (
        spark.read.table("energy_hourly")
        .groupBy("ts_utc")
        .count()
        .agg(F.coalesce(F.sum(F.when(F.col("count") > 1, 1)), F.lit(0)).alias("duplicate_hours"))
    )
