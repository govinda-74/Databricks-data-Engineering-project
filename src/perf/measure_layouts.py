"""Measure how the layout of a table's files changes the speed of a dashboard-style query.

    python src/perf/measure_layouts.py            # build the practice tables, measure, clean up
    python src/perf/measure_layouts.py --keep     # leave the schema energy.lab in place

The real fact table is a single small file, so there is nothing to speed up in it. This script
therefore makes practice copies in energy.lab, 50 times as large, and never changes a real table.
Results and explanation: docs/performance.md.
"""

import argparse
import json
import statistics
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

LAB = "energy.lab"
COPIES = 50
FACT = "energy.gold.fact_energy_hourly"
# Every query asks for another month and carries this run's number, so that no answer comes
# from the result cache, also when the script runs twice.
RUN = int(time.time())
MONTHS = ["2025-02", "2025-04", "2025-06", "2025-08", "2025-10", "2025-12", "2026-02"]

parser = argparse.ArgumentParser()
parser.add_argument("--profile", default="free-edition")
parser.add_argument("--warehouse", default="7217046c870b6b2e")
parser.add_argument("--keep", action="store_true")
args = parser.parse_args()


def api(method: str, path: str, body: dict | None = None) -> dict:
    command = ["databricks", "api", method, path, "--profile", args.profile]
    with tempfile.TemporaryDirectory() as folder:
        if body:
            file = Path(folder) / "body.json"
            file.write_text(json.dumps(body), encoding="utf-8")
            command += ["--json", f"@{file}"]
        done = subprocess.run(command, check=False, capture_output=True, text=True, encoding="utf-8")
    if done.returncode != 0:
        raise RuntimeError(done.stderr)
    return json.loads(done.stdout)


def sql(statement: str) -> str:
    """Run one statement, wait for it and return its id."""
    result = api("post", "/api/2.0/sql/statements", {
        "warehouse_id": args.warehouse, "statement": statement, "wait_timeout": "50s",
    })
    while result["status"]["state"] in ("PENDING", "RUNNING"):
        time.sleep(1)
        result = api("get", f"/api/2.0/sql/statements/{result['statement_id']}")
    if result["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(result["status"])
    return result["statement_id"]


def query(table: str, month: str) -> str:
    """Average solar output and price per hour of the day, for one month."""
    return f"""SELECT {RUN} AS run, f.hour_berlin, avg(f.generation_mwh), avg(f.price_eur_mwh)
FROM {table} f JOIN energy.gold.dim_energy_source s USING (energy_source_key)
WHERE s.series_name = 'solar'
  AND f.ts_utc >= '{month}-01' AND f.ts_utc < add_months(DATE'{month}-01', 1)
GROUP BY f.hour_berlin"""


def metrics(statement_id: str) -> dict:
    """What the warehouse recorded for this statement (it can take a few seconds to appear)."""
    path = f"/api/2.0/sql/history/queries?include_metrics=true&filter_by.statement_ids={statement_id}"
    for _ in range(20):
        found = api("get", path).get("res", [])
        if found and found[0].get("is_final"):
            if found[0]["metrics"].get("result_from_cache"):
                raise RuntimeError("this answer came from the cache, so its time means nothing")
            return found[0]["metrics"]
        time.sleep(2)
    raise RuntimeError("the query history did not fill in time")


def build(table: str, clustering: str) -> None:
    # Copy n is moved n * 3 years (1096 days) into the past. rand() mixes the rows over 64 files.
    sql(f"""CREATE OR REPLACE TABLE {table} AS
SELECT /*+ REPARTITION(64, r) */ * EXCEPT (r) FROM (
  SELECT f.ts_utc - make_dt_interval(CAST(n.id * 1096 AS INT)) AS ts_utc,
         f.* EXCEPT (ts_utc), rand(7) AS r
  FROM {FACT} f CROSS JOIN range({COPIES}) n)""")
    # Set afterwards, so that all copies start with the same mixed files. New tables here get
    # automatic clustering by default; NONE switches that off (Z-ORDER does not work with it).
    sql(f"ALTER TABLE {table} CLUSTER BY {clustering}")


sql(f"CREATE SCHEMA IF NOT EXISTS {LAB} COMMENT 'Practice tables for docs/performance.md, safe to drop'")
tables = {
    "mixed": (f"{LAB}.fact_mixed", "NONE"),
    "zorder": (f"{LAB}.fact_zorder", "NONE"),
    "liquid": (f"{LAB}.fact_liquid", "(ts_utc, energy_source_key)"),
}
with ThreadPoolExecutor(3) as pool:
    list(pool.map(lambda t: build(*t), tables.values()))
    list(pool.map(sql, [
        f"OPTIMIZE {tables['zorder'][0]} ZORDER BY (ts_utc, energy_source_key)",
        f"OPTIMIZE {tables['liquid'][0]} FULL",
    ]))

tables["real table"] = (FACT, "")
for table, _ in tables.values():
    sql(query(table, "2025-01"))  # warm-up, not counted
ids = {name: [] for name in tables}
for month in MONTHS:  # take turns, so a slow moment does not hit only one table
    for name, (table, _) in tables.items():
        ids[name].append(sql(query(table, month)))

print(f"{'table':12}{'ms (median)':>12}{'min-max':>12}{'files read':>12}{'skipped':>9}{'MB read':>9}")
for name in tables:
    with ThreadPoolExecutor(4) as pool:
        m = list(pool.map(metrics, ids[name]))
    ms = [x["execution_time_ms"] for x in m]
    files, pruned = (statistics.median(x.get(k, 0) for x in m) for k in ("read_files_count", "pruned_files_count"))
    mb = statistics.median(x.get("read_bytes", 0) for x in m) / 1e6
    print(f"{name:12}{statistics.median(ms):12.0f}{f'{min(ms)}-{max(ms)}':>12}{files:12.0f}{pruned:9.0f}{mb:9.1f}")

if not args.keep:
    sql(f"DROP SCHEMA {LAB} CASCADE")
