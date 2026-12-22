# Table speed and Delta features

**Short answer:** the gold tables need no tuning. `fact_energy_hourly` has 202,224 rows in one file of
1.4 MB, and a typical dashboard query on it takes about a quarter of a second. There is nothing in it to skip.

To see what file layout does on a larger table, `src/perf/measure_layouts.py` makes practice copies that
are 50 times as large (10.1 million rows) and runs the same query on each: *solar output and price per hour
of the day, for one month*.

Measured on 22 December 2026 on the 2X-Small serverless warehouse of Free Edition. Times are the middle
value of 7 runs, each for a different month, with no answers from the result cache.

| Table | Files in table | Files read | Data read | Time | Fastest to slowest |
|---|---:|---:|---:|---:|---:|
| Practice copy, rows mixed over many files | 64 | 65 | 159 MB | 302 ms | 289-467 ms |
| After `OPTIMIZE ... ZORDER BY (ts_utc, energy_source_key)` | 4 | 3 | 51 MB | 283 ms | 278-293 ms |
| Liquid clustering on the same columns | 3 | 4 | 135 MB | 334 ms | 332-339 ms |
| Real `fact_energy_hourly` | 1 | 2 | 1.4 MB | 257 ms | 246-295 ms |

"Files read" also counts the small table of energy sources that the query joins.

## What this shows

- **Z-ORDER cut the data read by about two thirds**, because rows of the same month now sit together and
  Delta can skip the other files.
- **The time hardly changed.** 302 and 283 ms are too close to call a win. Even 10 million rows are little work
  for this warehouse, and most of the time goes into starting and planning the query. Less data read starts to
  matter when tables reach many gigabytes.
- **Liquid clustering was not faster here.** With only 3 files there is almost nothing to skip.
- **So the real tables stay as they are.** They are rewritten in full every day, which would undo a manual
  `OPTIMIZE` anyway. They also use automatic clustering, where Databricks picks the columns itself. Z-ORDER
  cannot be combined with clustering; the practice copies had it switched off.

Repeat the measurement (about 75 seconds, removes its practice tables at the end):

```
python src/perf/measure_layouts.py
```

## Time travel and schema evolution

`src/perf/delta_features.sql` shows both, with these results:

| Feature | What happened |
|---|---|
| Time travel | Version 3 of `fact_energy_hourly` still shows the 7,656 rows from before the 2-year backfill; today's version has 202,224 |
| Schema evolution | 100 rows with an extra column were added. Delta created the column, and the 18,384 older rows show it as empty |
| Restore | All 18,484 rows were deleted by "mistake" and brought back with `RESTORE TABLE` |

Bronze uses schema evolution for real: `mergeSchema` in `src/ingest/bronze_autoloader.py` accepts new fields from the data sources.
