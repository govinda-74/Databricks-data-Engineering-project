# What drives German electricity prices? A Databricks data pipeline

[![CI](https://github.com/govinda-74/Databricks-data-Engineering-project/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/govinda-74/Databricks-data-Engineering-project/actions/workflows/ci.yml)

An end-to-end data engineering project on open German data. Every morning it downloads electricity
prices and generation from the Bundesnetzagentur (SMARD) and weather from the Deutscher Wetterdienst,
cleans and tests them, and refreshes a dashboard that shows how wind, sun and renewable energy relate
to the price of power, hour by hour.

**Author:** Govinda ([GitHub](https://github.com/govinda-74))

**Built with:** Databricks (Free Edition), PySpark, SQL, Delta Lake, Auto Loader, Lakeflow Declarative Pipelines,
Lakeflow Jobs, Unity Catalog, Declarative Automation Bundles (Asset Bundles), GitHub Actions, pytest

**[Kurzfassung auf Deutsch](#kurzfassung-auf-deutsch)** · [Results](#results) · [Architecture](#architecture) · [Skills and evidence](#skills-and-where-to-see-them) · [Run it](#run-it)

![Dashboard: German electricity prices next to renewable share, wind and sun](docs/images/dashboard.png)

## Results

Power is much cheaper in hours with a lot of renewable generation:

| Hours with | Average price | Compared with | Average price |
|---|---:|---|---:|
| Under 20% renewables | 276 EUR/MWh | 60% renewables or more | **63 EUR/MWh** |
| Little wind (under 8 km/h) | 141 EUR/MWh | Wind of 16 km/h or more | **59 EUR/MWh** |
| Little midday sun (under 5 min per hour) | 144 EUR/MWh | 20 min per hour or more | **47 EUR/MWh** |

In 1,054 hours the price was below zero.

*Day-ahead prices for 18 November 2024 to 23 December 2026, as calculated on 22 December 2026. The daily job
keeps adding data, so the live numbers move a little. They show what moves together, not proof of cause: demand is
not in the data, and wind, sun and season overlap.* More in [docs/gold-layer.md](docs/gold-layer.md).

## The project in numbers

| | |
|---|---|
| Period covered | 766 days, 18,384 hours, no duplicate hours |
| Sources | 12 SMARD series (price and 11 types of generation), weather for 6 cities |
| Main fact table | 202,224 rows (one per hour and energy source) |
| Daily job | 7 steps, 06:00 German time, 12 to 13 minutes, 7 scheduled runs in a row succeeded |
| Automatic tests | 33, run on every pull request and before every deployment |

## Architecture

```mermaid
flowchart LR
    S["SMARD API<br/>prices, generation"] --> L
    W["Bright Sky API<br/>DWD weather"] --> L
    L["Landing volume<br/>raw JSON"] -->|Auto Loader| B["Bronze<br/>raw tables"]
    B -->|"Lakeflow pipeline<br/>with quality rules"| SI["Silver<br/>clean hourly data"]
    SI -->|Spark SQL| G["Gold<br/>star schema"]
    G --> D["AI/BI dashboard"]
```

- **Lakeflow Jobs** runs these steps in order every day. If one fails, the later ones do not start and the dashboard keeps its last good data.
  If the data arrives but one energy source is more than 24 hours behind, the job still succeeds and sends a warning email.
- **Unity Catalog** holds all tables and controls who may see what.
- **GitHub Actions** tests every change and deploys `main` to Databricks.

### The daily job in practice

All 7 scheduled runs from 23 to 29 December 2026 succeeded:

![Run history of the daily job: nine runs, all succeeded, seven of them started by the scheduler at 06:00](docs/images/daily-runs.png)

*Run history in Databricks on 29 December 2026. The first and the last run in the list were started by hand and are not counted.*

## Skills and where to see them

| Skill | What was built | Evidence |
|---|---|---|
| Ingestion | Incremental loading of new and changed JSON files with Auto Loader | [bronze_autoloader.py](src/ingest/bronze_autoloader.py), [download_data.py](download_data.py) |
| PySpark | Reusable, tested functions for flattening, time zones, deduplication and joins | [silver_functions.py](src/silver/silver_functions.py) |
| Data quality | Lakeflow pipeline with rules that drop, warn or stop the run | [silver_pipeline.py](src/pipelines/silver_pipeline.py), [silver-layer.md](docs/silver-layer.md) |
| SQL and data modelling | Star schema, window functions, checks against silver | [gold_star_schema.sql](src/sql/gold_star_schema.sql), [gold_marts.sql](src/sql/gold_marts.sql), [data model](docs/gold-layer.md#data-model) |
| Orchestration | Scheduled job with dependencies, retries and an email on failure | [energy_job.yml](resources/energy_job.yml), [orchestration.md](docs/orchestration.md) |
| Monitoring | Warning email when one energy source falls behind, with a limit chosen from measured delays | [source_freshness_alert.yml](resources/source_freshness_alert.yml), [orchestration.md](docs/orchestration.md#warning-when-an-energy-source-falls-behind) |
| Testing and CI/CD | ruff and pytest on every pull request, automatic deployment with a safety check | [ci.yml](.github/workflows/ci.yml), [ci-cd.md](docs/ci-cd.md) |
| Governance and GDPR | Hashed emails, column masks, row filter, access rights, SCD Type 2 history | [masks.sql](resources/masks.sql), [grants.sql](resources/grants.sql), [gdpr.md](docs/gdpr.md) |
| Delta Lake and performance | MERGE, time travel, schema evolution, measured file layouts | [delta_features.sql](src/perf/delta_features.sql), [performance.md](docs/performance.md) |

## Problems worth talking about

- **The hour that happens twice.** When summer time ends, Germany has two hours called 02:00. Every row keeps
  its exact UTC time next to the Berlin time, so both hours survive. Tests cover both clock changes.
- **Data that changes after it was published.** SMARD's recent files are downloaded again every day. Silver updates
  existing hours instead of adding copies, and the run fails if any hour appears twice.
- **A job that succeeded with data missing.** On 29 December 2026 every step was green, but SMARD had stopped publishing
  wind and solar a day and a half earlier. The old check only asked if there was any generation at all. Now each source
  is checked on its own.
- **A mask that could have corrupted history.** Building the customer history reads a masked table. Without full
  access, the build would mistake hidden names for changed names. It checks its own access first and stops.
- **Tuning that was not needed.** On a copy with 10 million rows, Z-ORDER cut the data read by two thirds, but the
  query was hardly faster. The real tables are small, so they stay as they are.

## Privacy (GDPR / DSGVO)

**All customer and smart meter data in this project is fake**, made with the Faker library. It shows how
personal data can be handled in Unity Catalog. The energy and weather data is real.

- Emails are replaced by a salted SHA-256 hash. The salt is a Databricks secret and not in this repo.
- Names and postal codes are masked unless the reader is in a special group.
- A row filter shows people only the customers of their own region.
- `dim_customer` keeps every change of tariff or address (SCD Type 2).
- The `analysts` group is granted the gold tables only, not the raw data.

![Lineage graph: silver customers feeds dim_customer, which feeds fact_consumption_daily](docs/images/lineage.png)

*Unity Catalog records by itself how the tables feed each other. Owner names are removed from the picture.*

What was tested and what is not built is listed in [docs/gdpr.md](docs/gdpr.md).

## Kurzfassung auf Deutsch

**Was treibt die Strompreise in Deutschland?** Dieses Portfolio-Projekt ist eine vollständige Datenpipeline auf
Databricks. Sie lädt jeden Morgen um 6 Uhr Strompreise und Erzeugungsdaten der Bundesnetzagentur (SMARD) sowie
Wetterdaten des Deutschen Wetterdienstes, bereinigt und prüft sie und aktualisiert ein Dashboard.

- **Ergebnis:** In Stunden mit weniger als 20 % erneuerbarer Erzeugung kostete Strom im Schnitt 276 EUR/MWh,
  bei 60 % und mehr nur 63 EUR/MWh (Day-Ahead-Preise, 18.11.2024 bis 23.12.2026, Stand 22.12.2026). Das zeigt einen
  Zusammenhang, beweist aber keine Ursache.
- **Architektur:** Bronze-, Silver- und Gold-Schicht mit Delta Lake, Sternschema und Unity Catalog.
- **Datenqualität:** Feste Regeln in der Pipeline und 33 automatische Tests. Die doppelte Stunde bei der
  Zeitumstellung wird korrekt behandelt.
- **Betrieb:** Täglicher Job mit Wiederholungsversuchen und E-Mail bei Fehlern. Die ersten 7 geplanten Läufe
  (23. bis 29.12.2026) waren alle erfolgreich. GitHub Actions testet jede Änderung
  und spielt sie automatisch in Databricks ein.
- **Datenschutz (DSGVO):** Pseudonymisierte E-Mail-Adressen, maskierte Namen, Zeilenfilter nach Region und
  historisierte Kundendaten. **Alle Kundendaten sind frei erfunden.**

**Technik:** Databricks, PySpark, SQL, Delta Lake, Unity Catalog, Lakeflow, GitHub Actions, pytest

## Status

The pipeline, the dashboard, the GDPR part and the automatic deployment are finished. The daily job has run
by itself since 23 December 2026, and its first 7 scheduled runs all succeeded. Near-real-time streaming is planned and not built yet; today the data is
refreshed once a day.

## Run it

**Run the tests on your own computer.** No Databricks account is needed, only Python 3.12 and Java 17 or 21:

```
git clone https://github.com/govinda-74/Databricks-data-Engineering-project.git
cd Databricks-data-Engineering-project
pip install ".[test]"
pytest
```

**Download fresh data** into a local `landing/` folder (no API key needed):

```
pip install requests
python download_data.py --weeks 4
```

**Use your own Databricks workspace.** The setup starts with
[01_unity_catalog_setup.sql](setup/01_unity_catalog_setup.sql), which creates the catalog, the schemas and the storage
for raw files. The workspace address and the pipeline, dashboard and warehouse ids in [databricks.yml](databricks.yml) belong
to this project, so replace them with your own. How the job is deployed and started is in
[docs/orchestration.md](docs/orchestration.md).

<details>
<summary><b>Folders in this repo</b></summary>

| Path | What it is |
|---|---|
| `setup/` | Creates the `energy` catalog, schemas and landing volume |
| `download_data.py` | Downloads raw data from SMARD and Bright Sky |
| `landing/` | A 4-week sample of the raw files. The daily job writes to Databricks, not here |
| `src/ingest/` | Bronze: Auto Loader notebook |
| `src/silver/`, `src/pipelines/` | Silver: shared functions, a notebook version and the Lakeflow pipeline the daily job uses |
| `src/sql/` | Gold: star schema and answer tables |
| `src/gdpr/` | Fake customers, email hashing and customer history |
| `src/perf/` | Speed measurements and Delta features |
| `resources/` | Daily job, late-data warning, silver pipeline, masks and access rights |
| `dashboards/` | AI/BI dashboard definition |
| `tests/`, `ci/`, `.github/workflows/` | Tests, deployment check and CI/CD workflow |
| `databricks.yml` | Bundle settings for deploying with the Databricks CLI |
| `submit_job.py` | Starts one of the `*_job.json` files as a one-time job |
| `docs/` | Explanations of each part, the project plan and the data source guide |

</details>

## Data sources and licences

- Electricity prices and generation: Bundesnetzagentur | SMARD.de, licensed under
  [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
- Weather: Deutscher Wetterdienst (DWD), retrieved through the
  [Bright Sky](https://brightsky.dev/) API. Source: Deutscher Wetterdienst.
