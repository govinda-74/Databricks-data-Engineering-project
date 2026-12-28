# Gold layer

Gold holds the tables people ask questions of. It has two parts:

1. **A star schema** (`src/sql/gold_star_schema.sql`): facts (measurements) in the middle, dimensions (descriptions) around them.
2. **Answer tables** (`src/sql/gold_marts.sql`): small tables built only from the star schema. The dashboard reads `market_hourly`.

Everything is in `energy.gold` and is refilled in full on every run, so running it twice is safe.

## Data model

```mermaid
erDiagram
    dim_date ||--o{ fact_energy_hourly : "date_key"
    dim_energy_source ||--o{ fact_energy_hourly : "energy_source_key"
    dim_date ||--o{ fact_weather_hourly : "date_key"
    dim_weather_station ||--o{ fact_weather_hourly : "weather_station_key"
    dim_date {
        int date_key PK
        date date
        string day_name
        boolean is_weekend
    }
    dim_energy_source {
        int energy_source_key PK
        string source_name
        string source_group
        boolean is_renewable
    }
    dim_weather_station {
        bigint weather_station_key PK
        string city
        string station_name
        double latitude
        double longitude
    }
    fact_energy_hourly {
        timestamp ts_utc PK
        int energy_source_key PK
        int date_key FK
        double generation_mwh
        double price_eur_mwh
    }
    fact_weather_hourly {
        timestamp ts_utc PK
        string city PK
        bigint weather_station_key FK
        int date_key FK
        double temperature_c
        double wind_speed_kmh
        double sunshine_min
    }
```

`dim_customer` is not here yet: it comes with the GDPR work in Phase 6.

## Choices worth knowing

- **Two fact tables.** The plan names one, `fact_energy_hourly`. Weather is measured per city and generation per energy source, so putting both in one table would multiply the rows. `fact_weather_hourly` is what connects `dim_weather_station` to the data.
- **The price sits on every source row.** There is one price per hour but 11 sources, so it is repeated 11 times. Average it, never sum it.
- **Every hour has exactly 11 rows**, even when only the price is published. `generation_mwh` is then empty.
- **Station details come from bronze.** Silver does not keep names and coordinates, so `dim_weather_station` reads them from `energy.bronze.weather_raw`.
- **Which silver?** The `silver_schema` setting in `src/sql/gold_job.json` decides. It is `energy.silver_lakeflow` (the pipeline); change it to `energy.silver` for the notebook version.
- **Keys are not enforced by Databricks.** The notebooks test them and stop with an error if a key repeats, a dimension row is missing, or the totals differ from silver.

## Answer tables

| Table | One row per | Contents |
|---|---|---|
| `market_hourly` | hour | price, renewable share, average weather, 7-day rolling price, rank of the hour within its day |
| `market_daily` | day | average / lowest / highest price, renewable share, negative-price hours |
| `price_by_renewable_band` | band of renewable share | average and median price |
| `price_by_weather_band` | band of wind or midday sunshine | average price |

The rolling price needs at least 144 of the last 168 hours, otherwise it is left empty.

## Results (18 Nov 2024 to 23 Dec 2026)

| Renewable share | Hours | Average price (EUR/MWh) |
|---|---|---|
| Under 20% | 250 | 276 |
| 20-30% | 1,581 | 179 |
| 30-40% | 2,398 | 151 |
| 40-50% | 3,050 | 138 |
| 50-60% | 3,095 | 121 |
| 60% and over | 7,944 | 63 |

- **Wind:** hours with little wind (under 8 km/h) averaged 141 EUR/MWh; hours with 16 km/h or more averaged 59.
- **Midday sun:** between 10:00 and 15:00, hours with under 5 minutes of sun averaged 144 EUR/MWh; hours with 20 minutes or more averaged 47.
- **Negative prices:** 1,054 hours had a price below zero.

The charts show what moves together, not proof of cause: demand is not in the data, and wind, sun and season overlap.

**Late prices:** SMARD had no prices for 19 December 2026 when these results were taken. They arrived later, and the daily job added them to gold.

## Dashboard

![Dashboard](images/dashboard.png)

"German electricity prices: weather and renewables", saved in `dashboards/energy_prices.lvdash.json`. It has a date filter, four headline numbers for the chosen period, and six charts: price and renewable share over time (each day plus the 7-day average), a heatmap of price by hour and month, and price by renewable share, wind and midday sun. It is published with shared data permissions: people it is shared with see the data through the owner's access and need none of their own to `energy.gold`.

## How to run it

Upload the two notebooks to `/Workspace/Users/<you>/energy-pipeline/src/sql/`, then from PowerShell in `D:\databricks\energy-pipeline`:

```
python submit_job.py src/sql/gold_job.json
```
