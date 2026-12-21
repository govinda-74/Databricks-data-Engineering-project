# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze ingestion with Auto Loader
# MAGIC
# MAGIC Reads the raw JSON files in the landing volume into bronze Delta tables:
# MAGIC
# MAGIC | Source folder | Bronze table |
# MAGIC |---|---|
# MAGIC | `/Volumes/energy/bronze/landing/smard/<series>/<week_start_ms>.json` | `energy.bronze.smard_raw` |
# MAGIC | `/Volumes/energy/bronze/landing/weather/<city>/<YYYY-MM-DD>.json` | `energy.bronze.weather_raw` |
# MAGIC
# MAGIC Bronze keeps each file's content unchanged (one row per file) and adds two audit columns:
# MAGIC `_source_file` (which file the row came from) and `_ingested_at` (when it was loaded).
# MAGIC
# MAGIC Auto Loader remembers which files it has already loaded (in the checkpoint), so each run
# MAGIC only picks up new files. `trigger(availableNow=True)` processes everything new, then stops.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "energy"
LANDING = f"/Volumes/{CATALOG}/bronze/landing"
# Auto Loader state (which files were seen, inferred schema) lives in its own volume,
# kept apart from the raw data.
CHECKPOINTS = f"/Volumes/{CATALOG}/bronze/checkpoints"

SOURCES = {
    # source folder -> bronze table
    "smard": f"{CATALOG}.bronze.smard_raw",
    "weather": f"{CATALOG}.bronze.weather_raw",
}

# COMMAND ----------


def ingest(source: str, table: str) -> None:
    """Incrementally load every new JSON file under landing/<source>/ into a bronze table."""
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "true")  # each file is one JSON document
        .option("cloudFiles.inferColumnTypes", "true")
        # The downloader rewrites the newest SMARD week (and the last weather days) in place.
        # Without this, Auto Loader would skip a file it has seen before, even if it changed.
        .option("cloudFiles.allowOverwrites", "true")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/{source}/schema")
        .load(f"{LANDING}/{source}/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    query = (
        stream.writeStream.option("checkpointLocation", f"{CHECKPOINTS}/{source}/checkpoint")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(table)
    )
    query.awaitTermination()


for source, table in SOURCES.items():
    ingest(source, table)

# COMMAND ----------

import json

counts = {table: spark.table(table).count() for table in SOURCES.values()}
print(counts)
dbutils.notebook.exit(json.dumps(counts))
