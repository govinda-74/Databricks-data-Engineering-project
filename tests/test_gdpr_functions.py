"""Tests for hiding emails and building the customer history, using tiny hand-made DataFrames."""

import hashlib
from datetime import date

from gdpr_functions import TRACKED_COLUMNS, pseudonymise_email, scd2_changes
from pyspark.sql import functions as F

COLUMNS = ["customer_id", *TRACKED_COLUMNS]
CURRENT_SCHEMA = ", ".join(f"{c} string" for c in COLUMNS)
SNAPSHOT_SCHEMA = CURRENT_SCHEMA + ", snapshot_date date"
NOV_1 = date(2026, 11, 1)


def customer(customer_id, tariff="Basis", city="Berlin"):
    return (customer_id, "Erika Muster", "hash", "10115", city, "Berlin", "east", tariff)


def changes(spark, current, snapshot):
    result = scd2_changes(
        spark.createDataFrame(current, CURRENT_SCHEMA),
        spark.createDataFrame([(*row, NOV_1) for row in snapshot], SNAPSHOT_SCHEMA),
    )
    return sorted((r.customer_id, r.merge_key or "insert", r.tariff) for r in result.collect())


def test_email_becomes_salted_hash_and_is_removed(spark):
    df = spark.createDataFrame([("a@example.com",)], "email string")
    row = pseudonymise_email(df, F.lit("salt")).first().asDict()
    assert row == {"email_hash": hashlib.sha256(b"salta@example.com").hexdigest()}


def test_same_email_written_differently_gives_same_hash(spark):
    df = spark.createDataFrame([("a@example.com",), (" A@Example.com ",)], "email string")
    assert pseudonymise_email(df, F.lit("salt")).distinct().count() == 1


def test_other_salt_gives_other_hash(spark):
    df = spark.createDataFrame([("a@example.com",)], "email string")
    assert pseudonymise_email(df, F.lit("one")).first() != pseudonymise_email(df, F.lit("two")).first()


def test_unchanged_customer_gives_no_rows(spark):
    assert changes(spark, [customer("C1")], [customer("C1")]) == []


def test_new_customer_is_only_inserted(spark):
    assert changes(spark, [], [customer("C1")]) == [("C1", "insert", "Basis")]


def test_changed_tariff_closes_old_and_inserts_new(spark):
    assert changes(spark, [customer("C1"), customer("C2")], [customer("C1", tariff="Öko"), customer("C2")]) == [
        ("C1", "C1", "Öko"),
        ("C1", "insert", "Öko"),
    ]


def test_change_from_empty_value_is_noticed(spark):
    assert len(changes(spark, [customer("C1", city=None)], [customer("C1")])) == 2
