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

## Results on the sample data (30 Nov to 21 Dec 2026)

| Renewable share | Hours | Average price (EUR/MWh) | Median |
|---|---|---|---|
| Under 20% | 71 | 383 | 290 |
| 20-30% | 34 | 433 | 344 |
| 30-40% | 69 | 258 | 253 |
| 40-50% | 92 | 212 | 198 |
| 50-60% | 118 | 183 | 183 |
| 60% and over | 87 | 151 | 147 |

- Hours with little wind (under 8 km/h) averaged 369 EUR/MWh; hours with 16 km/h or more averaged 175.
- At midday, sunnier hours were cheaper (282 down to 192), but the sunniest group has only 10 hours and was also windier, so this is weak evidence.
- No hour had a negative price.

Read these with care: this is three weeks of one December, the averages are pulled up by 3 and 4 December (up to 937 EUR/MWh), and demand is not in the data. The charts show what moves together, not proof of cause.

**Gap in the source:** SMARD's file has no prices for 19 December 2026, so that day has no price in gold.

## Dashboard

"German electricity prices: weather and renewables", built from `dashboards/energy_prices.lvdash.json`. It has a date filter, four headline numbers for the chosen period and five charts (price per day, renewable share per day, and price by renewable share, wind and midday sunshine). It is published without shared credentials, so a viewer needs their own access to `energy.gold`.

## How to run it

Upload the two notebooks to `/Workspace/Users/<you>/energy-pipeline/src/sql/`, then from PowerShell in `D:\databricks\energy-pipeline`:

```
databricks jobs submit --json "@src/sql/gold_job.json" --profile free-edition
```
