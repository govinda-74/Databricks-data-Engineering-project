# Databricks notebook source
# MAGIC %md
# MAGIC # GDPR 1: make up customers and smart meter readings
# MAGIC
# MAGIC **Every person in this data is invented** with the Faker library. The emails use
# MAGIC `example.com`, a domain reserved for examples, so they can never reach anyone.
# MAGIC
# MAGIC | Table | One row per |
# MAGIC |---|---|
# MAGIC | `energy.bronze.customers_raw` | customer **and** monthly snapshot (1 Oct, 1 Nov, 1 Dec 2026) |
# MAGIC | `energy.bronze.meter_readings_raw` | customer **and** hour |
# MAGIC
# MAGIC Between snapshots some customers change tariff, move or join. The history table needs that.
# MAGIC The random numbers have a fixed start value, so running this again gives the same people.

# COMMAND ----------

# MAGIC %pip install faker==37.4.0 --quiet

# COMMAND ----------

import random
from datetime import date

from faker import Faker
from pyspark.sql import functions as F

SEED = 42
CUSTOMERS = 300
fake = Faker("de_DE")
Faker.seed(SEED)
rng = random.Random(SEED)

TARIFFS = ["Basis", "Öko", "Dynamisch"]
# Real places, so postal code, city and region fit together. (postal code, city, state, region)
PLACES = [
    ("20095", "Hamburg", "Hamburg", "north"),
    ("28195", "Bremen", "Bremen", "north"),
    ("30159", "Hannover", "Niedersachsen", "north"),
    ("24103", "Kiel", "Schleswig-Holstein", "north"),
    ("80331", "München", "Bayern", "south"),
    ("90402", "Nürnberg", "Bayern", "south"),
    ("70173", "Stuttgart", "Baden-Württemberg", "south"),
    ("79098", "Freiburg", "Baden-Württemberg", "south"),
    ("50667", "Köln", "Nordrhein-Westfalen", "west"),
    ("40213", "Düsseldorf", "Nordrhein-Westfalen", "west"),
    ("60311", "Frankfurt am Main", "Hessen", "west"),
    ("44135", "Dortmund", "Nordrhein-Westfalen", "west"),
    ("10115", "Berlin", "Berlin", "east"),
    ("04109", "Leipzig", "Sachsen", "east"),
    ("01067", "Dresden", "Sachsen", "east"),
    ("99084", "Erfurt", "Thüringen", "east"),
]


def new_customer(number):
    postal_code, city, state, region = rng.choice(PLACES)
    return {
        "customer_id": f"C{number:05d}",
        "full_name": f"{fake.first_name()} {fake.last_name()}",
        "email": f"kunde{number:05d}@example.com",
        "postal_code": postal_code,
        "city": city,
        "state": state,
        "region": region,
        "tariff": rng.choice(TARIFFS),
    }


def change_tariff(customer):
    customer["tariff"] = rng.choice([t for t in TARIFFS if t != customer["tariff"]])


def move(customer):
    place = rng.choice([p for p in PLACES if p[1] != customer["city"]])
    customer["postal_code"], customer["city"], customer["state"], customer["region"] = place


def snapshot(customers, day):
    return [{**c, "snapshot_date": day} for c in customers]


# COMMAND ----------

customers = [new_customer(n) for n in range(1, CUSTOMERS + 1)]
rows = snapshot(customers, date(2026, 10, 1))

# November: 30 other tariffs, 8 moves
picked = rng.sample(customers, 38)
for c in picked[:30]:
    change_tariff(c)
for c in picked[30:]:
    move(c)
rows += snapshot(customers, date(2026, 11, 1))

# December: 20 other tariffs, 4 moves, 10 new customers
picked = rng.sample(customers, 24)
for c in picked[:20]:
    change_tariff(c)
for c in picked[20:]:
    move(c)
customers += [new_customer(n) for n in range(CUSTOMERS + 1, CUSTOMERS + 11)]
rows += snapshot(customers, date(2026, 12, 1))

schema = (
    "customer_id string, full_name string, email string, postal_code string, city string, "
    "state string, region string, tariff string, snapshot_date date"
)
(
    spark.createDataFrame(rows, schema)
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("energy.bronze.customers_raw")
)
spark.sql("COMMENT ON TABLE energy.bronze.customers_raw IS 'FAKE customers made with Faker. Treated as personal data for the GDPR demo'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Smart meter readings
# MAGIC One reading per hour from 1 Oct to 21 Dec 2026, German time. Use is low at night and high in the evening.
# MAGIC `hash` gives each customer and hour its own fixed "random" number, so a rerun gives the same readings.

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "UTC")

first_day = (
    spark.table("energy.bronze.customers_raw")
    .groupBy("customer_id")
    .agg(F.min("snapshot_date").alias("since"))
)
hours = spark.sql("""
    SELECT explode(sequence(to_utc_timestamp('2026-10-01', 'Europe/Berlin'),
                            to_utc_timestamp('2026-12-22', 'Europe/Berlin') - INTERVAL 1 HOUR,
                            INTERVAL 1 HOUR)) AS ts_utc
""")
local = F.from_utc_timestamp("ts_utc", "Europe/Berlin")
hour = F.hour(local)
daily_shape = (
    F.when(hour < 6, 0.15).when(hour < 9, 0.40).when(hour < 17, 0.28).when(hour < 22, 0.60).otherwise(0.30)
)
household_size = 0.6 + F.pmod(F.hash("customer_id"), F.lit(100)) / 100  # 0.60 to 1.59
noise = 0.7 + F.pmod(F.hash("customer_id", "ts_utc"), F.lit(61)) / 100  # 0.70 to 1.30

(
    first_day.crossJoin(hours)
    .where(F.to_date(local) >= F.col("since"))
    .select("customer_id", "ts_utc", F.round(daily_shape * household_size * noise, 3).alias("consumption_kwh"))
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("energy.bronze.meter_readings_raw")
)
spark.sql("COMMENT ON TABLE energy.bronze.meter_readings_raw IS 'FAKE hourly smart meter readings for the GDPR demo'")
