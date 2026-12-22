"""Tests for the silver transformations, using tiny hand-made DataFrames."""

from datetime import date, datetime, timezone

import pytest
from pyspark.sql import functions as F
from silver_functions import (
    GENERATION_SOURCES,
    add_time_columns,
    average_weather,
    flatten_smard,
    flatten_weather,
    join_weather,
    keep_latest,
    pivot_energy,
)

HOUR_MS = 3_600_000
# 2026-12-01 00:00 UTC in epoch milliseconds
DEC_1_MS = 1796083200000

SMARD_SCHEMA = (
    "meta_data struct<created:bigint,version:bigint>, series array<array<double>>, "
    "_source_file string, _ingested_at timestamp"
)
WEATHER_SCHEMA = (
    "weather array<struct<timestamp:string,source_id:bigint,temperature:double,wind_speed:double,"
    "wind_gust_speed:double,wind_direction:bigint,cloud_cover:bigint,sunshine:bigint,solar:double,"
    "precipitation:double,relative_humidity:bigint,pressure_msl:double,condition:string>>, "
    "_source_file string, _ingested_at timestamp"
)


def smard_file(series, week_ms, points, created_ms, ingested):
    """A bronze SMARD row as Auto Loader would load it."""
    return (
        {"created": created_ms, "version": 1},
        [[float(t), v] for t, v in points],
        f"/Volumes/energy/bronze/landing/smard/{series}/{week_ms}.json",
        ingested,
    )


def weather_hour(ts, temperature=None, wind_speed=None):
    return (ts, 1, temperature, wind_speed, None, None, None, None, None, None, None, None, "dry")


def weather_file(city, day, hours, ingested):
    return (hours, f"/Volumes/energy/bronze/landing/weather/{city}/{day}.json", ingested)


def utc(text):
    """A UTC moment, for timestamp inputs. (A plain datetime would be read as PC local time.)"""
    return datetime.fromisoformat(text).replace(tzinfo=timezone.utc)


def wall(text):
    """A plain wall-clock time, to compare with ts_berlin (timestamp_ntz)."""
    return datetime.fromisoformat(text)


def utc_text(df, col="ts_utc"):
    """Timestamps as UTC text, so the check does not depend on the PC's time zone."""
    return [r[0] for r in df.select(F.date_format(col, "yyyy-MM-dd HH:mm")).collect()]


# ---------------------------------------------------------------- time and daylight saving


def test_dec_1_constant_is_right():
    assert datetime.fromtimestamp(DEC_1_MS / 1000, timezone.utc) == utc("2026-12-01 00:00:00")


def test_october_clock_change_gives_two_0200_hours(spark):
    """25 Oct 2026: Berlin goes 03:00 -> 02:00, so 02:00 happens twice."""
    df = spark.createDataFrame(
        [(utc("2026-10-25 00:00:00"),), (utc("2026-10-25 01:00:00"),)], "ts_utc timestamp"
    )
    rows = add_time_columns(df).orderBy("ts_utc").collect()

    assert [r.ts_berlin for r in rows] == [wall("2026-10-25 02:00:00")] * 2
    assert [r.utc_offset_hours for r in rows] == [2, 1]  # summer time, then winter time


def test_march_clock_change_skips_0200(spark):
    """29 Mar 2026: Berlin jumps 02:00 -> 03:00, so 02:00 never happens."""
    df = spark.createDataFrame(
        [(utc("2026-03-29 00:00:00"),), (utc("2026-03-29 01:00:00"),)], "ts_utc timestamp"
    )
    rows = add_time_columns(df).orderBy("ts_utc").collect()

    assert [r.ts_berlin for r in rows] == [wall("2026-03-29 01:00:00"), wall("2026-03-29 03:00:00")]
    assert [r.utc_offset_hours for r in rows] == [1, 2]


def test_late_utc_evening_is_next_day_in_berlin(spark):
    df = spark.createDataFrame([(utc("2026-12-21 23:00:00"),)], "ts_utc timestamp")
    row = add_time_columns(df).first()

    assert row.date_berlin == date(2026, 12, 22)
    assert row.hour_berlin == 0


# ---------------------------------------------------------------- keep_latest


def test_keep_latest_keeps_one_row_per_key(spark):
    df = spark.createDataFrame(
        [("a", 1, "old"), ("a", 2, "new"), ("b", 1, "only")], "key string, version int, label string"
    )
    out = {r.key: r.label for r in keep_latest(df, ["key"], [F.col("version").desc()]).collect()}

    assert out == {"a": "new", "b": "only"}


# ---------------------------------------------------------------- SMARD


def test_smard_explodes_and_drops_unpublished_hours(spark):
    points = [(DEC_1_MS, 10.0), (DEC_1_MS + HOUR_MS, 20.0), (DEC_1_MS + 2 * HOUR_MS, None)]
    bronze = spark.createDataFrame(
        [smard_file("solar", DEC_1_MS, points, 1, utc("2026-12-02 06:00:00"))], SMARD_SCHEMA
    )
    rows = flatten_smard(bronze).orderBy("ts_utc").collect()

    assert [r.value for r in rows] == [10.0, 20.0]  # the null hour is gone
    assert utc_text(flatten_smard(bronze).orderBy("ts_utc")) == ["2026-12-01 00:00", "2026-12-01 01:00"]
    assert rows[0].ts_berlin == wall("2026-12-01 01:00:00")


def test_smard_reads_series_from_folder_and_labels_it(spark):
    bronze = spark.createDataFrame(
        [
            smard_file("price_day_ahead", DEC_1_MS, [(DEC_1_MS, 85.5)], 1, utc("2026-12-02 06:00:00")),
            smard_file("lignite", DEC_1_MS, [(DEC_1_MS, 5000.0)], 1, utc("2026-12-02 06:00:00")),
            smard_file("wind_onshore", DEC_1_MS, [(DEC_1_MS, 9000.0)], 1, utc("2026-12-02 06:00:00")),
        ],
        SMARD_SCHEMA,
    )
    out = {r.series_name: r for r in flatten_smard(bronze).collect()}

    assert (out["price_day_ahead"].category, out["price_day_ahead"].unit) == ("price", "EUR/MWh")
    assert out["price_day_ahead"].is_renewable is None
    assert (out["lignite"].unit, out["lignite"].is_renewable) == ("MWh", False)
    assert out["wind_onshore"].is_renewable is True


def test_smard_redownloaded_week_keeps_newest_value(spark):
    """The newest week is downloaded again each day; the newer file wins, even if loaded first."""
    old = smard_file("solar", DEC_1_MS, [(DEC_1_MS, 10.0)], created_ms=100, ingested=utc("2026-12-03 06:00:00"))
    new = smard_file(
        "solar",
        DEC_1_MS,
        [(DEC_1_MS, 12.5), (DEC_1_MS + HOUR_MS, 30.0)],
        created_ms=200,
        ingested=utc("2026-12-02 06:00:00"),
    )
    rows = flatten_smard(spark.createDataFrame([old, new], SMARD_SCHEMA)).orderBy("ts_utc").collect()

    assert [r.value for r in rows] == [12.5, 30.0]  # one row per hour, newest value


# ---------------------------------------------------------------- weather


def test_weather_midnight_repeat_keeps_own_day_copy(spark):
    """Each day file also holds the next day's 00:00. The next day's own file wins."""
    day1 = weather_file(
        "berlin",
        "2026-12-01",
        [weather_hour("2026-12-01T23:00:00+00:00", 3.0), weather_hour("2026-12-02T00:00:00+00:00", 1.0)],
        ingested=utc("2026-12-03 06:00:00"),  # loaded later on purpose
    )
    day2 = weather_file(
        "berlin",
        "2026-12-02",
        [weather_hour("2026-12-02T00:00:00+00:00", 2.0)],
        ingested=utc("2026-12-02 06:00:00"),
    )
    out = flatten_weather(spark.createDataFrame([day1, day2], WEATHER_SCHEMA)).orderBy("ts_utc")
    rows = out.collect()

    assert utc_text(out) == ["2026-12-01 23:00", "2026-12-02 00:00"]  # midnight only once
    assert [r.temperature for r in rows] == [3.0, 2.0]
    assert rows[0].city == "berlin"


def test_weather_drops_empty_rows_but_keeps_partial_ones(spark):
    hours = [
        weather_hour("2026-12-01T00:00:00+00:00"),  # nothing measured
        weather_hour("2026-12-01T01:00:00+00:00", wind_speed=12.0),  # only wind
    ]
    bronze = spark.createDataFrame(
        [weather_file("munich", "2026-12-01", hours, utc("2026-12-02 06:00:00"))], WEATHER_SCHEMA
    )
    rows = flatten_weather(bronze).collect()

    assert len(rows) == 1
    assert (rows[0].wind_speed, rows[0].temperature) == (12.0, None)


# ---------------------------------------------------------------- energy_hourly pivot


def smard_long(spark, values):
    """smard_hourly-shaped rows, all for one hour."""
    hour = utc("2026-12-01 12:00:00")
    data = [(name, hour, value) for name, value in values.items()]
    return add_time_columns(spark.createDataFrame(data, "series_name string, ts_utc timestamp, value double"))


def test_pivot_renewable_share(spark):
    values = {s: 0.0 for s in GENERATION_SOURCES}
    values.update({"price_day_ahead": 90.0, "solar": 300.0, "wind_onshore": 100.0, "lignite": 600.0})
    row = pivot_energy(smard_long(spark, values)).first()

    assert row.price_eur_mwh == 90.0
    assert row.renewable_mwh == 400.0
    assert row.total_generation_mwh == 1000.0
    assert row.renewable_share == pytest.approx(0.4)
    assert row.is_complete is True


def test_pivot_flags_missing_sources_as_incomplete(spark):
    row = pivot_energy(smard_long(spark, {"solar": 50.0, "lignite": 50.0})).first()

    assert row.renewable_share == pytest.approx(0.5)
    assert row.is_complete is False
    assert row.price_eur_mwh is None


def test_pivot_no_generation_gives_no_share(spark):
    row = pivot_energy(smard_long(spark, {s: 0.0 for s in GENERATION_SOURCES})).first()

    assert row.renewable_share is None  # no divide by zero


# ---------------------------------------------------------------- weather on energy_hourly

WEATHER_HOURLY_SCHEMA = (
    "city string, ts_utc timestamp, temperature double, wind_speed double, cloud_cover double, "
    "sunshine double, solar double, precipitation double"
)


def test_average_weather_averages_cities_and_skips_missing_values(spark):
    noon = utc("2026-12-01 12:00:00")
    weather = spark.createDataFrame(
        [
            ("berlin", noon, 2.0, 10.0, 100.0, 0.0, 0.0, 0.0),
            ("munich", noon, 6.0, None, 50.0, 30.0, 0.1, 1.0),  # no wind reading
        ],
        WEATHER_HOURLY_SCHEMA,
    )
    row = average_weather(weather).first()

    assert row.avg_temperature_c == 4.0  # (2 + 6) / 2
    assert row.avg_wind_speed_kmh == 10.0  # only Berlin had wind, so not (10 + 0) / 2
    assert row.avg_cloud_cover_pct == 75.0
    assert row.weather_cities == 2


def test_join_weather_matches_exact_hour_and_keeps_hours_without_weather(spark):
    energy = spark.createDataFrame(
        [(utc("2026-12-01 12:00:00"), 90.0), (utc("2026-12-01 13:00:00"), 95.0)],
        "ts_utc timestamp, price_eur_mwh double",
    )
    weather = spark.createDataFrame(
        [("berlin", utc("2026-12-01 12:00:00"), 3.0, 15.0, 80.0, 0.0, 0.0, 0.0)],
        WEATHER_HOURLY_SCHEMA,
    )
    out = join_weather(energy, average_weather(weather)).orderBy("ts_utc")
    rows = out.collect()

    assert out.count() == 2  # no energy hour lost, none doubled
    assert (rows[0].price_eur_mwh, rows[0].avg_temperature_c, rows[0].weather_cities) == (90.0, 3.0, 1)
    assert (rows[1].price_eur_mwh, rows[1].avg_temperature_c, rows[1].weather_cities) == (95.0, None, 0)
