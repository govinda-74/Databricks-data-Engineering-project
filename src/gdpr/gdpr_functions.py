"""Plain functions for the customer (GDPR) part, kept apart from the notebooks so pytest can test them."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# A change in any of these starts a new version of the customer in dim_customer.
TRACKED_COLUMNS = ["full_name", "email_hash", "postal_code", "city", "state", "region", "tariff"]


def pseudonymise_email(df: DataFrame, salt) -> DataFrame:
    """Replace `email` with `email_hash`, a salted SHA-256.

    The same email always gives the same hash, so tables can still be joined on it.
    `salt` is a column, so that the real one can come from secret() and never appear in code.
    """
    clean = F.lower(F.trim(F.col("email")))
    return df.withColumn("email_hash", F.sha2(F.concat(salt, clean), 256)).drop("email")


def scd2_changes(current: DataFrame, snapshot: DataFrame) -> DataFrame:
    """Rows to MERGE into the history table (SCD Type 2).

    `current`  = the current version of every customer.
    `snapshot` = all customers as they were on `snapshot_date`.

    A changed customer gives two rows: one with merge_key = customer_id, which closes the
    old version, and one with merge_key = NULL, which matches nothing and so is inserted.
    A new customer gives only the second row. An unchanged customer gives none.
    """
    cur = current.select(
        F.col("customer_id").alias("_id"), *[F.col(c).alias(f"_{c}") for c in TRACKED_COLUMNS]
    )
    same = F.lit(True)
    for c in TRACKED_COLUMNS:
        same = same & F.col(c).eqNullSafe(F.col(f"_{c}"))

    joined = snapshot.join(cur, F.col("customer_id") == F.col("_id"), "left")
    is_new = F.col("_id").isNull()
    columns = ["customer_id", *TRACKED_COLUMNS, "snapshot_date"]

    to_insert = joined.where(is_new | ~same).select(F.lit(None).cast("string").alias("merge_key"), *columns)
    to_close = joined.where(~is_new & ~same).select(F.col("customer_id").alias("merge_key"), *columns)
    return to_insert.unionByName(to_close)
