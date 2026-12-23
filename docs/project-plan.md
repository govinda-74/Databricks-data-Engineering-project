# Databricks energy market pipeline: project plan

Dec 18, 2026 · Govinda

## Goal

Build one end-to-end Databricks pipeline over about 9 weeks that turns open German energy and weather data into analytics tables, and that covers all 17 skills German data engineering job ads ask for most.

The question the pipeline answers: **how do weather and renewable generation drive German electricity prices, hour by hour?** It uses hourly prices and generation from SMARD (Bundesnetzagentur) and hourly weather from DWD (Deutscher Wetterdienst). Both are free, public and German, which gives you a story to tell in interviews with energy, utility and consulting employers.

When it is done, a recruiter or hiring manager should see:

- A public GitHub repo with a clear README, an architecture diagram and a short German summary
- Bronze, silver and gold Delta tables, governed in Unity Catalog
- Scheduled jobs (weather hourly, prices daily) feeding streaming tables, with data quality checks
- Unit tests and a GitHub Actions pipeline that deploys with Databricks Asset Bundles
- A small dashboard with 3 or 4 charts that answer the question above

It is written for a beginner: each phase teaches one group of skills, and each ends with something you can commit and show.

## Architecture

The pipeline follows the medallion pattern on Databricks Free Edition, with incremental hourly and daily jobs, Unity Catalog governance and GitHub-based deployment around it.

*Diagram: Data flows left to right through bronze, silver and gold (architecture · 5 stages, 3 platform layers)*

Sources land as raw JSON, bronze keeps them unchanged, silver cleans and checks them, and gold serves the star schema and dashboard. The three bands underneath apply to every stage.

## Skill map

Every one of the 17 skills has a concrete place in the project and a piece of evidence a reviewer can open in the repo.

| # | Skill | Concrete step in this project | Phase | Evidence in the repo |
| --- | --- | --- | --- | --- |
| 1 | Python and PySpark | Parse SMARD JSON and DWD weather, join them on the hour, window functions for 24h rolling averages and daily price rank | 2, 3 | `src/energy/transformations.py` |
| 2 | SQL | Gold tables and dashboard queries in Spark SQL with CTEs and aggregations | 4 | `src/sql/gold_*.sql` |
| 3 | Delta Lake | MERGE upserts for late or corrected data, schema evolution when a new source appears, time travel to compare reruns, OPTIMIZE and Z-ORDER | 2, 3, 7 | `notebooks/delta_features_demo.py` |
| 4 | Medallion architecture | Bronze raw files, silver cleaned hourly tables, gold business tables in separate schemas | 2 to 4 | Unity Catalog schemas `bronze`, `silver`, `gold` |
| 5 | Data ingestion | Daily incremental loads from the SMARD and Bright Sky (DWD) APIs into a volume, picked up by Auto Loader | 2, 9 | `src/ingest/`, `bronze` tables |
| 6 | Data modeling | Star schema: hourly energy fact plus date, energy source and weather station dimensions; SCD Type 2 customer dimension | 4, 6 | `docs/data_model.png`, `dim_customer` with `valid_from` / `valid_to` |
| 7 | Unity Catalog | One catalog, three schemas, grants for an `analysts` group, lineage graph screenshot | 1, 6 | `resources/grants.sql`, lineage screenshot in README |
| 8 | Orchestration | One Databricks Job (Workflow) running ingest, then the declarative pipeline, then gold, on a daily schedule | 5, 9 | `resources/energy_job.yml` |
| 9 | Data quality | Expectations in a Lakeflow Declarative Pipeline (formerly DLT): no null timestamps, prices in a sane range, no duplicate hours | 3, 5 | `src/pipelines/silver_pipeline.py`, quality metrics screenshot |
| 10 | Git and CI/CD | GitHub Actions runs lint and tests on every pull request and deploys the bundle on merge to main | 7 | `.github/workflows/ci.yml`, `databricks.yml` |
| 11 | Testing | pytest unit tests for every transformation on small hand-made DataFrames | 3, 7 | `tests/` with a coverage badge |
| 12 | Cloud basics | README section mapping each part to Azure (ADLS Gen2, Data Factory, Key Vault); optional stretch: run bronze on ADLS with an Azure free account | 8 | `docs/azure_mapping.md` |
| 13 | Infrastructure as code | Optional stretch: Terraform for the catalog, schemas and grants | 8 | `infra/terraform/` |
| 14 | Performance tuning | Partition silver by date, compare a query before and after OPTIMIZE and Z-ORDER, note what the query profile shows | 7 | `docs/performance.md` with timings |
| 15 | GDPR (DSGVO) | Synthetic customer and smart meter data (Faker): pseudonymize emails with salted SHA-256, mask names with a Unity Catalog column mask | 6 | `src/gdpr/`, `resources/masks.sql` |
| 16 | Documentation | README with architecture diagram, setup steps, results and a German summary (Kurzfassung) | 8 | `README.md`, `docs/` |
| 17 | Certification | Study for Databricks Certified Data Engineer Associate alongside phases 1 to 7; book the exam after phase 9 | all | Certificate on LinkedIn and in the README |

Skills 12 and 13 are stretch goals because the free edition runs on serverless compute in a Databricks-managed account, so you cannot attach your own Azure storage there.

**Bonus skill, Structured Streaming (phase 9):** incremental streaming tables, watermarks for late data, continuous vs. triggered pipelines and a replayed live feed. It also gives you a strong interview topic: when streaming is worth its cost and when batch is enough. Evidence: `src/streaming/` and `docs/streaming.md`.

## Phases

The work runs in 9 phases. Each one ends with a commit you can show, so the repo looks alive on GitHub from week 1.

### Phase 1: Setup and Databricks basics

- [ ] Sign up for [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) (serverless only, one workspace, one SQL warehouse)
- [ ] Create catalog `energy` with schemas `bronze`, `silver`, `gold` and a volume `energy.bronze.landing` for raw files
- [ ] Create a GitHub repo, connect it as a Git folder in the workspace
- [ ] In a notebook, test a request to `smard.de` and `api.brightsky.dev`. Free Edition only allows outbound calls to trusted domains, so note whether they work
- [ ] Learn: notebooks, Spark DataFrames, `display()`, the Catalog Explorer

**Deliverable:** repo skeleton, catalog and schemas, a README stub.

### Phase 2: Bronze ingestion

- [ ] Write `src/ingest/smard.py`: download hourly day-ahead price (filter 4169, region DE-LU) and generation by source (solar 4068, wind onshore 4067, wind offshore 1225, lignite 1223, gas 4071 and others) as JSON
- [ ] Write `src/ingest/weather.py`: download hourly temperature, wind speed, sunshine and cloud cover from [Bright Sky](https://github.com/jdemaeyer/brightsky) (DWD data) for 5 to 10 stations spread across Germany
- [ ] Land the files in the volume, one folder per source and day. If the API calls were blocked in phase 1, run these scripts in a scheduled GitHub Action and upload the files with the Databricks CLI
- [ ] Read the folders with Auto Loader (`cloudFiles`) into bronze Delta tables, adding `_ingested_at` and `_source_file` columns
- [ ] Backfill 2 years of history once, then load only new days

**Deliverable:** bronze tables that grow by one day per run, without reloading old files.

### Phase 3: Silver cleaning and quality

- [ ] Flatten the JSON into one row per hour and source, convert epoch milliseconds to UTC and Europe/Berlin timestamps, handle the daylight saving hour
- [ ] Deduplicate and MERGE into silver so corrected values from SMARD replace old ones
- [ ] Pivot generation into one row per hour with a column per source; join weather averaged across stations
- [ ] Move the logic into a Lakeflow Declarative Pipeline with expectations (drop rows with null timestamps, warn on prices outside -500 to 1,000 EUR/MWh, fail on duplicate hours)
- [ ] Write pytest tests for each transformation function using small DataFrames

**Deliverable:** `silver.energy_hourly` and `silver.weather_hourly`, a passing test suite, a screenshot of the pipeline quality metrics.

### Phase 4: Gold layer and data model

- [ ] Build a star schema: `fact_energy_hourly`, `dim_date`, `dim_energy_source`, `dim_weather_station`
- [ ] Write gold tables in Spark SQL: renewable share per day, average price by renewable share band, hours with negative prices, price vs. wind speed and sunshine
- [ ] Use window functions: 7 day rolling price, daily rank of the most expensive hours
- [ ] Build a Databricks AI/BI dashboard with 3 or 4 charts on the gold tables

**Deliverable:** gold tables, a data model diagram, a dashboard screenshot.

### Phase 5: Orchestration

- [ ] Create one Databricks Job with three tasks: ingest, then the declarative pipeline, then gold refresh
- [ ] Schedule it daily at 06:00 Europe/Berlin, add retries and an email alert on failure
- [ ] Keep within the free limits: one active pipeline per type and 5 concurrent job tasks

**Deliverable:** a job that has run successfully for 7 days in a row (screenshot of the run history).

### Phase 6: Governance and GDPR

- [ ] Generate synthetic customers and smart meter readings with Faker (names, emails, postal codes, tariffs). Say clearly in the README that this data is fake
- [ ] Pseudonymize emails with salted SHA-256 in silver; keep the salt in a Databricks secret
- [ ] Add a Unity Catalog column mask on names and a row filter by region
- [ ] Build `dim_customer` as SCD Type 2 with MERGE, so tariff changes keep history
- [ ] Grant `SELECT` on gold to an `analysts` group and nothing on bronze; screenshot the lineage graph

**Deliverable:** `src/gdpr/`, `resources/grants.sql`, a short DSGVO section in the README.

### Phase 7: CI/CD, testing and performance

- [ ] Package everything as a Databricks Asset Bundle (`databricks.yml`) with `dev` and `prod` targets
- [ ] GitHub Actions: on pull request run ruff and pytest; on merge to main run `databricks bundle validate` and `databricks bundle deploy -t prod`
- [ ] Store the workspace host and token as GitHub secrets, never in the repo
- [ ] Show Delta features: time travel to an earlier version, schema evolution when a new column arrives, OPTIMIZE and Z-ORDER on `fact_energy_hourly`
- [ ] Time a typical dashboard query before and after; write the numbers in `docs/performance.md`

**Deliverable:** green CI badge, deployed bundle, performance notes.

### Phase 8: Documentation and stretch goals

- [ ] README: problem, architecture diagram, data model, how to run it, results with 2 or 3 charts, what you learned, Kurzfassung auf Deutsch
- [ ] `docs/azure_mapping.md`: how the same design runs on Azure (ADLS Gen2 for the volume, Data Factory or Jobs for orchestration, Key Vault for secrets)
- [ ] Stretch: Terraform for catalog, schemas and grants; or bronze on ADLS with an Azure free account
- [ ] Write a LinkedIn post with the dashboard screenshot and the repo link

**Deliverable:** a portfolio-ready repo.

### Phase 9: Near-real-time streaming

None of the sources push live events (SMARD publishes daily, weather updates hourly), so this phase builds the pipeline the streaming way: new data flows through incrementally within the hour, and a replay producer simulates a true live feed.

- [ ] **Hourly polling:** split the job in two. A weather job runs every hour and drops new Bright Sky files into the volume; the SMARD job stays daily. If hourly runs use up the Free Edition daily quota, poll every 3 hours instead
- [ ] **Bronze stays Auto Loader:** each run picks up only files it has not seen, using the same checkpoint, with `trigger(availableNow=True)`
- [ ] **Silver and gold as streaming tables:** in the Lakeflow Declarative Pipeline, define silver as streaming tables that read bronze with `spark.readStream`, and gold aggregates as materialized views. Run the pipeline in triggered mode at the end of each polling job, so it costs nothing between runs
- [ ] **Stateful streaming:** compute the hourly national weather average across stations with a 1-hour window and a 2-hour watermark, so late station readings are still counted and old state is dropped
- [ ] **Replay producer (simulated live stream):** write `src/streaming/replay_producer.py`, which takes a past week of SMARD and weather data and writes one small JSON file per historical hour into `landing/replay/` every 10 seconds. Point a second Auto Loader source at that folder
- [ ] **Live demo:** switch the pipeline to continuous mode for about 15 minutes while the producer runs, watch rows arrive in the pipeline graph and on the dashboard, record a short screen capture, then switch back to triggered mode to save quota
- [ ] **Freshness metric:** add a gold view comparing event time with `_ingested_at`, and a dashboard tile showing data lag in minutes
- [ ] Stretch: replace the file drop with a real message broker (Kafka on a free Confluent Cloud tier) and read it with Spark’s Kafka source

**Deliverable:** `src/streaming/`, an hourly job, streaming tables in the pipeline graph, a screen capture of the replay demo, `docs/streaming.md` explaining batch vs. streaming trade-offs.

## Timeline

At 8 to 10 hours a week the project takes about 9 weeks, with the certification exam about 2 weeks after.

*Diagram: A portfolio-ready project in 9 weeks, exam about 2 weeks later (timeline · 9 phases over 9 weeks)*

Bronze and silver take the longest because they are where most learning happens. Streaming comes last because it upgrades a pipeline that already works in batch. The daily job needs 7 clean days, so it runs in the background while you work on governance.

## Repository structure

One repo holds code, pipeline definitions, tests and docs, deployed as a single Databricks Asset Bundle.

```
energy-market-pipeline/
├── databricks.yml              # bundle: dev and prod targets
├── resources/
│   ├── energy_job.yml          # daily job: SMARD ingest -> pipeline -> gold
│   ├── weather_hourly_job.yml  # hourly job: weather ingest -> pipeline
│   ├── silver_pipeline.yml     # declarative pipeline definition
│   ├── grants.sql
│   └── masks.sql
├── src/
│   ├── ingest/                 # smard.py, weather.py
│   ├── energy/                 # PySpark transformation functions
│   ├── pipelines/              # streaming tables with expectations
│   ├── streaming/              # replay_producer.py, watermark logic
│   ├── sql/                    # gold_*.sql
│   └── gdpr/                   # synthetic data, pseudonymization, SCD2
├── notebooks/                  # exploration and Delta feature demos
├── tests/                      # pytest unit tests
├── infra/terraform/            # stretch goal
├── docs/                       # architecture, data model, performance, streaming, azure_mapping
├── .github/workflows/ci.yml
└── README.md
```

Keep transformation logic in plain Python functions under `src/energy/` and call them from notebooks and pipelines. That is what makes them testable with pytest.

## Presenting it and next steps

Recruiters spend under a minute on a repo, so the README’s first screen has to carry the project.

- **Top of the README:** one sentence on the question, the architecture diagram, a dashboard screenshot, badges for CI and tests
- **Results:** 2 or 3 findings with numbers from your own gold tables, for example how prices change on hours with high wind generation
- **CV line:** “Built a near-real-time Databricks pipeline (PySpark, Structured Streaming, Delta Lake, Unity Catalog, Asset Bundles, GitHub Actions) on Bundesnetzagentur and DWD open data”
- **Interview story:** be ready to explain one bug you fixed (the daylight saving hour is a good one) and why you chose MERGE over append
- **German:** a Kurzfassung in the README; even basic German in a summary signals effort to German employers

**Next steps**

- [ ] Start phase 1 this week: free edition account, catalog, GitHub repo
- [ ] Ask me for the starter repo (bundle, folder layout, CI workflow, first ingest script) when you want it
- [ ] Pick an exam date for the Data Engineer Associate about 2 weeks after week 9

## Sources

- [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- [SMARD filter ids and regions (eta-nexus docs)](https://eta-nexus.readthedocs.io/en/latest/_sources/connections/smard.rst.txt)
- [SMARD data usage terms](https://www.smard.de/en/datennutzung)
- [Bright Sky, a free JSON API for DWD data](https://github.com/jdemaeyer/brightsky)
