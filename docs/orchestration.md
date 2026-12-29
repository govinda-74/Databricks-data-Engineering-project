# Orchestration: the daily job

One Databricks job, `energy_daily`, keeps everything up to date without anyone pressing a button.
It runs every day at 06:00 German time and is defined in `resources/energy_job.yml`.

```mermaid
flowchart LR
    A[fetch_new_data] --> B[bronze] --> C[silver_pipeline] --> D[gold_star_schema] --> E[gold_marts] --> F[refresh_dashboard]
    E --> G[check_sources]
```

| Task | What it does |
|---|---|
| `fetch_new_data` | Runs `download_data.py` on Databricks and writes new files into the landing volume |
| `bronze` | Auto Loader adds only new or changed files to the bronze tables |
| `silver_pipeline` | Runs the Lakeflow pipeline `energy_silver_pipeline`, including its data quality checks |
| `gold_star_schema`, `gold_marts` | Refill the gold tables and stop with an error if a check fails |
| `refresh_dashboard` | Reruns the published dashboard's queries, so visitors see the new data |
| `check_sources` | Sends a warning email if an energy source is more than 24 hours behind |

## Choices worth knowing

- **Each task waits for the one before it.** If one fails, the later ones do not run and the dashboard keeps its last results.
- **The download runs inside Databricks.** Free Edition only allows some websites, but a test on 22 December 2026 reached both smard.de and api.brightsky.dev. No PC and no stored password are needed.
- **Retries.** The download is tried up to 4 times, 10 minutes apart, because public websites are sometimes briefly down. Other tasks are retried once.
- **Missed days repair themselves.** Each run looks back 4 weeks and downloads files that are missing. It also refreshes the last 2 SMARD weeks and the last 2 weather days, because those can still change.
- **Email on failure** goes to the person who deployed the job.
- **Late data is a warning, not a failure.** See [below](#warning-when-an-energy-source-falls-behind).
- **Cheaper mode.** `performance_target: STANDARD` can start more slowly but uses less of the free quota. A run is stopped after 2 hours.
- **Only the pipeline version of silver is updated.** The notebook version (`energy.silver`) is not part of the job, so it stays as it was after its last manual run.

## Warning when an energy source falls behind

SMARD sometimes publishes one source later than the others. The data that did arrive is fine, so the job should
finish and refresh the dashboard. But somebody should know about the gap.

`check_sources` looks up the newest published hour of each of the 11 energy sources. If one is more than
24 hours old, Databricks sends an email that lists the late sources. The task itself stays green. While a source is late,
each daily run sends one email.

**Why 24 hours?** Older versions of the gold table (Delta time travel) show how old the newest hour was at each
06:00 run in the first week:

| Run | Solar | Wind (both) | Other 8 sources | Warning |
|---|---:|---:|---:|---|
| 23 December | 2 h | 3 h | 3 h | no |
| 24 December | 2 h | 2 h | 2 h | no |
| 25 December | 7 h | 2 h | 2 h | no |
| 26 December | 31 h | 2 h | 2 h | solar |
| 27 December | 31 h | 3 h | 3 h | solar |
| 28 December | 31 h | 12 h | 3 h | solar |
| 29 December | 36 h | 36 h | 3 h | solar, wind onshore, wind offshore |

2 to 3 hours is normal. Delays of 7 or 12 hours are only a late evening or night. Above 24 hours, a full day is missing.
One week is little data, so the limit may need changing. It is in the query in `resources/source_freshness_alert.yml`.

The check covers the energy sources only, not prices or weather.

## First run (22 December 2026)

All 6 tasks succeeded in 12.5 minutes. The hours in gold had no duplicates, and the dashboard's queries ran right after gold finished.

## First week (23 to 29 December 2026)

All 7 scheduled runs succeeded without a retry, in 12 to 13 minutes each.

![Run history of the daily job](images/daily-runs.png)

A successful run does not mean the source is complete. On 29 December, SMARD had published no wind or solar values
after the 18:00 hour on 27 December. Gold leaves the renewable share empty for such hours, and later runs fill them in
once SMARD publishes the values.

## How to use it

From PowerShell in `D:\databricks\energy-pipeline`:

```
databricks bundle deploy -t prod --profile free-edition
databricks bundle run energy_daily -t prod --profile free-edition
```

The first command sends changes in the code or the job to Databricks. The second starts a run right now.
To pause the daily run, set `schedule_status: PAUSED` under `prod` in `databricks.yml` and deploy again.

Normally you need neither: GitHub deploys every change of `main` by itself, see [ci-cd.md](ci-cd.md).
The silver pipeline is part of the deployment too (`resources/silver_pipeline.yml`).

The one-time jobs (`*_job.json`) still read their code from `/Workspace/Users/<you>/energy-pipeline/`.
Upload changed files there before starting one of them.
