# PROJECT-CONTEXT: Databricks energy market pipeline

> **For Claude in the new account:** this file is a handoff from Gourav's previous Claude project. Please save its contents to this project's memory (one document per subject is fine), then use it as the starting context. It was exported on 20 December 2026.

---

## 1. Who and why

- **Owner:** Gourav, a beginner in Databricks.
- **Goal:** build one portfolio project that shows the data engineering skills German employers hire for, and use it to get a data engineering job in Germany.
- **Working style so far:** step-by-step guidance pitched at a learner's level; each phase should end with something that can be committed and shown on GitHub.

## 2. Chosen project and design

**Energy market pipeline on open German data**, answering: *how do weather and renewable generation drive German electricity prices, hour by hour?*

- **Data sources**
  - **SMARD** (Bundesnetzagentur): hourly day-ahead wholesale prices (DE-LU, from Oct 2018) and hourly generation by source (solar, wind on/offshore, lignite, hard coal, gas, biomass, hydro and more, from Dec 2014). JSON, no API key.
  - **Bright Sky** (open-source API over DWD data): hourly temperature, wind speed, sunshine, cloud cover, solar radiation, precipitation. JSON, no API key.
  - Optional later: raw **DWD Climate Data Center** hourly station files (zipped CSV), as extra Auto Loader practice.
  - **Synthetic customers and smart meter readings** generated with Faker, used only for the GDPR masking and SCD Type 2 parts (README must say this data is fake).
- **Platform:** Databricks **Free Edition** (serverless only, one workspace, one SQL warehouse, non-commercial use).
- **Architecture:** medallion on Unity Catalog. Catalog `energy`, schemas `bronze`, `silver`, `gold`, volume `energy.bronze.landing` for raw files.
  - Bronze: raw JSON loaded by Auto Loader (`cloudFiles`, `trigger(availableNow=True)`), with `_ingested_at` and `_source_file`.
  - Silver: flattened hourly rows, UTC + Europe/Berlin timestamps (daylight saving hour handled), MERGE dedup, Lakeflow Declarative Pipeline (formerly DLT) with expectations.
  - Gold: star schema (`fact_energy_hourly`, `dim_date`, `dim_energy_source`, `dim_weather_station`, SCD2 `dim_customer`), Spark SQL gold tables, AI/BI dashboard.
- **Engineering:** Databricks Asset Bundles (`dev`/`prod`), GitHub Actions (ruff + pytest on PR, bundle deploy on merge), pytest for every transformation, OPTIMIZE/Z-ORDER and performance notes, Azure mapping doc, optional Terraform.

## 3. The plan (9 phases, about 9 weeks at 8 to 10 h/week)

1. Setup and Databricks basics (account, catalog, GitHub repo, test outbound access to SMARD and Bright Sky)
2. Bronze ingestion (SMARD + Bright Sky scripts, Auto Loader, 2-year backfill)
3. Silver cleaning and quality (expectations, MERGE, pytest)
4. Gold layer and data model (star schema, window functions, dashboard)
5. Orchestration (one Databricks Job, daily 06:00 Europe/Berlin, 7 clean days)
6. Governance and GDPR (Faker data, salted SHA-256, UC column mask and row filter, SCD2, grants, lineage)
7. CI/CD, testing and performance (bundle, GitHub Actions, Delta features, timings)
8. Documentation and stretch goals (README with German Kurzfassung, Azure mapping, Terraform, LinkedIn post)
9. **Near-real-time streaming** (added 2026-12-20): hourly weather polling job (SMARD stays daily; drop to every 3 h if quota is tight), silver as streaming tables and gold as materialized views in triggered mode, 1-hour window with 2-hour watermark for late station readings, `src/streaming/replay_producer.py` that replays a past week one hour every 10 seconds into `landing/replay/`, a ~15-minute continuous-mode live demo recorded on screen, a data-freshness gold view and tile, stretch goal Kafka on free Confluent Cloud.

The plan maps 17 skills to concrete steps and evidence: Python/PySpark, SQL, Delta Lake, medallion, ingestion, data modeling (star schema, SCD2), Unity Catalog, orchestration, data quality, Git and CI/CD, testing, cloud basics (Azure), IaC (Terraform), performance tuning, GDPR (DSGVO), documentation, certification (Databricks Certified Data Engineer Associate, exam about 2 weeks after week 9). Structured Streaming is a bonus skill from phase 9.

Planned repo name and layout: `energy-market-pipeline/` with `databricks.yml`, `resources/` (energy_job.yml, weather_hourly_job.yml, silver_pipeline.yml, grants.sql, masks.sql), `src/` (ingest, energy, pipelines, streaming, sql, gdpr), `notebooks/`, `tests/`, `infra/terraform/`, `docs/`, `.github/workflows/ci.yml`, `README.md`.

Full detail is in `docs/project-plan.md` next to this file.

## 4. Key technical facts

- **Free Edition caveat:** outbound internet only to trusted domains. If `smard.de` or `api.brightsky.dev` are blocked from a notebook, run the download script in a scheduled GitHub Action (or locally) and upload with `databricks fs cp -r ./landing dbfs:/Volumes/energy/bronze/landing --overwrite`. Limits: one active pipeline per type, 5 concurrent job tasks.
- **SMARD API:** `https://www.smard.de/app/chart_data/{filter}/{region}/index_hour.json` lists weekly timestamps, then `.../{filter}/{region}/{filter}_{region}_hour_{ts}.json` gives the data. Price filter **4169**, region **DE-LU**. Generation region **DE**, e.g. solar 4068, wind onshore 4067, wind offshore 1225, lignite 1223, gas 4071.
- **Licences:** SMARD CC BY 4.0, credit "Bundesnetzagentur | SMARD.de". SMARD is still reviewing the licensing of wholesale (day-ahead) prices in its HEDWIG proceedings, so **do not commit bulk price files**; keep `landing/` in `.gitignore`. DWD / Bright Sky CC BY 4.0, credit "Deutscher Wetterdienst". README line: *Data: Bundesnetzagentur | SMARD.de (CC BY 4.0); Deutscher Wetterdienst via Bright Sky (CC BY 4.0).*
- **download_data.py:** pulls 12 SMARD series and weather for 6 cities into `landing/smard/<series>/<week_start_ms>.json` and `landing/weather/<city>/<YYYY-MM-DD>.json`; skips files it has (except the latest SMARD week and last 2 weather days), retries 3 times, 0.2 s between calls. **Not yet run end to end** (the old Claude environment blocked those sites). First run: `pip install requests` then `python download_data.py --weeks 4`; full backfill `--weeks 110`.

## 5. Files and where they live

Gourav keeps project files on a Windows PC at **`D:\databricks`**. Save new project files there too, not only in the cloud.

```
D:\databricks\energy-pipeline\
├── PROJECT-CONTEXT.md          # this file
├── download_data.py            # SMARD + Bright Sky downloader
└── docs\
    ├── project-plan.md         # full 9-phase plan (Markdown export, includes Phase 9)
    └── data-sources-guide.md   # endpoints, samples, loading steps, licences
```

The plan and data guide were also online pages in the old account (these links belong to the old account and only open there unless shared):
- Project plan: https://claude.ai/artifact/Enifeh31xRZ3zdnsMbfpKF
- Data sources guide: https://claude.ai/artifact/AgggPyJjuBQjTqK9V4PztG

In the new account, treat the Markdown files in `docs\` as the source of truth. If the plan is edited, keep the Markdown copy in `D:\databricks\energy-pipeline\docs\` in step.

## 6. Decision history

- **2026-12-18:** Gourav asked for a project that shows data engineering skills relevant to the German job market. Claude proposed the SMARD + DWD energy pipeline on Databricks Free Edition; Gourav asked first for the full list of skills to show (17 skills, listed above).
- **2026-12-18:** Gourav asked to turn the skills into a project plan. Plan written: 8 phases over 8 weeks, each skill tied to a step and evidence file. Flagged the Free Edition outbound-domain limit with the GitHub Actions fallback.
- **2026-12-18:** Gourav asked for real datasets. Confirmed SMARD (prices, generation) and Bright Sky (DWD weather), all free, no key, CC BY 4.0. Wrote the data sources guide and `download_data.py`.
- **2026-12-18:** Gourav asked to keep files on local disk. Everything copied to `D:\databricks\energy-pipeline\` with Markdown exports of the plan and guide.
- **2026-12-20:** Gourav asked what the data is about (prices, generation by source, weather) and whether streaming updates are possible. Answer: near-real-time, not true streaming, since SMARD is daily and weather hourly. Gourav said "yes add", so **Phase 9 near-real-time streaming** was added; plan now runs 9 weeks, Structured Streaming added as a bonus skill, CV line updated to "near-real-time Databricks pipeline (PySpark, Structured Streaming, Delta Lake, Unity Catalog, Asset Bundles, GitHub Actions)".
- **2026-12-20:** Gourav decided to move the project to a new Claude account; this file was exported for that.

## 7. Where things stand and next steps

Nothing has been built in Databricks yet; the work so far is planning, data source research and the download script.

1. Run `python download_data.py --weeks 4` locally and check the `landing\` folder fills up.
2. Start Phase 1: create the Databricks Free Edition account, catalog `energy` with schemas and volume, a GitHub repo `energy-market-pipeline`, and test whether a notebook can reach SMARD and Bright Sky.
3. Ask Claude for the **starter repo** (bundle `databricks.yml`, folder layout, CI workflow, first ingest script). This was the next likely ask in the old project.
4. Pick a date for the Databricks Certified Data Engineer Associate exam, about 2 weeks after week 9.
