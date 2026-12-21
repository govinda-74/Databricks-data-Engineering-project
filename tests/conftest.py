"""Shared test setup: one Spark session for all tests.

On Databricks the notebook already has a Spark session, so the tests use it.
On a PC (or GitHub Actions) a small local Spark session is started instead.
"""

import os
import sys

import pytest
from pyspark.sql import SparkSession

# Don't write __pycache__ folders into the workspace or repo.
sys.dont_write_bytecode = True

ON_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ


@pytest.fixture(scope="session")
def spark():
    if ON_DATABRICKS:
        session = SparkSession.builder.getOrCreate()
    else:
        session = (
            SparkSession.builder.master("local[1]")
            .appName("energy-pipeline-tests")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    # Same as the silver notebook: all timestamps are read and shown in UTC.
    session.conf.set("spark.sql.session.timeZone", "UTC")
    yield session
    if not ON_DATABRICKS:
        session.stop()
