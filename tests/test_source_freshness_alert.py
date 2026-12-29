"""Tests for the warning when an energy source falls behind.

They run the real query from resources/source_freshness_alert.yml on small made-up tables.
"""

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml

ALERT_FILE = Path(__file__).parent.parent / "resources" / "source_freshness_alert.yml"


@pytest.fixture
def late_sources(spark):
    """Runs the alert's query. Give it the hours each source published, as {name: [hours ago, ...]}."""
    alert = yaml.safe_load(ALERT_FILE.read_text(encoding="utf-8"))["resources"]["alerts"]["energy_source_freshness"]
    query = alert["query_text"].replace("energy.gold.", "")

    def run(published: dict[str, list[float]], not_published: dict[str, list[float]] | None = None):
        now = datetime.now(timezone.utc)
        keys = {name: key for key, name in enumerate(published, start=1)}
        rows = [
            (now - timedelta(hours=h), keys[name], mwh)
            for hours_by_source, mwh in ((published, 0.0), (not_published or {}, None))
            for name, hours in hours_by_source.items()
            for h in hours
        ]
        spark.createDataFrame([(k, n) for n, k in keys.items()], "energy_source_key INT, source_name STRING") \
            .createOrReplaceTempView("dim_energy_source")
        spark.createDataFrame(rows, "ts_utc TIMESTAMP, energy_source_key INT, generation_mwh DOUBLE") \
            .selectExpr("*", "CAST(ts_utc AS TIMESTAMP_NTZ) AS ts_berlin") \
            .createOrReplaceTempView("fact_energy_hourly")
        return [(row.energy_source, row.hours_behind) for row in spark.sql(query).collect()]

    return run


def test_no_warning_when_all_sources_are_recent(late_sources):
    assert late_sources({"Solar": [2.5, 3.5], "Lignite": [23.5]}) == []


def test_only_the_late_sources_are_listed_worst_first(late_sources):
    assert late_sources({"Solar": [26.5, 27.5], "Wind onshore": [42.5], "Lignite": [2.5]}) == [
        ("Wind onshore", 42),
        ("Solar", 26),
    ]


def test_hours_without_a_value_do_not_count_as_data(late_sources):
    # Gold has a row for every source and hour, and leaves it empty when SMARD has not published it yet.
    assert late_sources({"Solar": [36.5], "Lignite": [2.5]}, not_published={"Solar": [2.5]}) == [("Solar", 36)]


def test_a_source_without_any_data_is_late(late_sources):
    assert late_sources({"Solar": [], "Lignite": [2.5]}) == [("Solar", None)]


def test_zero_generation_is_data(late_sources):
    # Solar is 0 at night. That is a published value, not a gap.
    assert late_sources({"Solar": [2.5]}) == []
