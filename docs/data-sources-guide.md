# Energy pipeline: real data sources and download guide

Dec 18, 2026 · Govinda

## Datasets at a glance

Three real, free, no-signup sources cover everything the project needs, and all three answered with live data on 18 December 2026.

| Dataset | Publisher | What you get | Format | Granularity and history | Updated | Licence |
| --- | --- | --- | --- | --- | --- | --- |
| [SMARD](https://www.smard.de/en) day-ahead price | Bundesnetzagentur | Wholesale price for the DE-LU bidding zone, EUR/MWh | JSON over HTTP, no key | Hourly (also quarter-hourly), from Oct 2018 | Daily, the next day’s prices appear the day before | CC BY 4.0, wholesale prices under review (see Licences) |
| SMARD generation by source | Bundesnetzagentur | Solar, wind onshore and offshore, lignite, hard coal, gas, biomass, hydro and more, MWh | JSON over HTTP, no key | Hourly, from Dec 2014 | Daily | CC BY 4.0 |
| [Bright Sky](https://brightsky.dev/) weather | Open-source API on DWD data | Temperature, wind speed, sunshine, cloud cover, solar radiation, precipitation per hour | JSON over HTTP, no key | Hourly, by coordinates or station | Continuously | DWD terms (CC BY 4.0) |
| [DWD Climate Data Center](https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/hourly/) hourly observations | Deutscher Wetterdienst | Same measurements as raw station files, 15 parameter folders | Zipped semicolon-separated text, one zip per station | Hourly, decades back (Berlin-Tempelhof from 1951) | `recent` daily, `historical` yearly | CC BY 4.0 |

**Recommendation:** use SMARD and Bright Sky for the main pipeline because both are simple JSON APIs. Use the raw DWD files as an optional second weather source later, because parsing zipped station files is good Auto Loader practice.

## SMARD: electricity prices and generation

SMARD serves each series as weekly JSON files, so you always make two calls: one for the list of weeks, then one per week.

**Step 1, list the weeks:**

```
https://www.smard.de/app/chart_data/{filter}/{region}/index_{resolution}.json
```

Returns `{"timestamps": [...]}`: the start of every week in Unix milliseconds. For the price series there are about 430 weeks.

**Step 2, get one week:**

```
https://www.smard.de/app/chart_data/{filter}/{region}/{filter}_{region}_{resolution}_{timestamp}.json
```

Returns `meta_data` and `series`, a list of `[timestamp_ms, value]` pairs: 168 rows for an hourly week. Hours that are not published yet come back as `null`, so filter those out.

**Series to download** (`resolution` = `hour`):

| Series | Filter id | Region | Unit |
| --- | --- | --- | --- |
| Day-ahead price | 4169 | DE-LU | EUR/MWh |
| Solar | 4068 | DE | MWh |
| Wind onshore | 4067 | DE | MWh |
| Wind offshore | 1225 | DE | MWh |
| Lignite | 1223 | DE | MWh |
| Hard coal | 4069 | DE | MWh |
| Natural gas | 4071 | DE | MWh |
| Biomass | 4066 | DE | MWh |
| Hydro | 1226 | DE | MWh |
| Other renewables | 1228 | DE | MWh |
| Other conventional | 1227 | DE | MWh |
| Pumped storage | 4070 | DE | MWh |

**Verified sample**, price week starting `1797202800000` (Monday 14 Dec 2026, 00:00 Berlin):

```
{"meta_data": {"version": 1, "created": 1797510459968},
 "series": [[1797202800000, 172.41],
            [1797206400000, 168.19],
            [1797210000000, 160.73], ...]}
```

120 of the 168 hours were filled (through 18 December) and the rest were `null`. In the solar series for the same week, night hours are `0.0` and the peak was 14,840 MWh around midday.

**Things to handle in silver:** timestamps are UTC milliseconds that mark local midnight Berlin time, so convert with `from_utc_timestamp(..., 'Europe/Berlin')`; the current week fills in day by day, so you re-download it daily and MERGE on timestamp instead of appending.

## DWD weather

The same DWD measurements come two ways. Bright Sky is the easy one; the raw DWD files are the original source.

### Bright Sky API (recommended)

```
https://api.brightsky.dev/weather?lat=52.52&lon=13.40&date=2026-12-17&last_date=2026-12-18
```

No API key. Give coordinates (or `dwd_station_id`) and a date range; it picks the nearest DWD stations and fills gaps from neighbours.

**Verified sample**, Berlin, 17 Dec 2026, 00:00 UTC:

```
{"timestamp": "2026-12-17T00:00:00+00:00", "source_id": 312070,
 "temperature": 4.5, "wind_speed": 9.7, "wind_gust_speed": 18.0,
 "cloud_cover": 100, "sunshine": 0, "solar": 0.0,
 "precipitation": 0.0, "pressure_msl": 1016.6,
 "relative_humidity": 90, "condition": "dry", "icon": "cloudy", ...}
```

The response also has a `sources` list naming the stations used (here Berlin-Friedrichshain, Berlin-Tempelhof, Berlin-Dahlem and Potsdam). Keep it: it becomes your `dim_weather_station` table.

**Locations to use:** one city per region gives a fair national picture. A starting set: Berlin (52.52, 13.40), Hamburg (53.55, 9.99), Munich (48.14, 11.58), Frankfurt (50.11, 8.68), Cologne (50.94, 6.96). Add a North Sea coast point such as Emden (53.37, 7.21) because offshore wind is generated there.

### Raw DWD files (optional, later)

```
https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/hourly/{parameter}/{recent|historical}/
```

- Parameter folders include `air_temperature`, `wind`, `sun`, `solar`, `cloudiness` and `precipitation`
- `recent` holds roughly the last 500 days and updates daily; `historical` holds older years
- Each station is one zip, for example `stundenwerte_TU_00433_akt.zip` for Berlin-Tempelhof air temperature
- Station ids, coordinates and dates are in `TU_Stundenwerte_Beschreibung_Stationen.txt` in the same folder; column meanings are in the English `DESCRIPTION_...pdf` there

## Download script

`download_data.py` (attached in the chat) pulls all 12 SMARD series and weather for 6 cities into a `landing/` folder as raw JSON, exactly the shape bronze should store.

```
pip install requests
python download_data.py --weeks 4      # first test: last 4 weeks, a few minutes
python download_data.py --weeks 110    # backfill about 2 years
```

It writes:

```
landing/smard/<series>/<week_start_ms>.json      # e.g. landing/smard/solar/1797202800000.json
landing/weather/<city>/<YYYY-MM-DD>.json         # e.g. landing/weather/berlin/2026-12-17.json
```

How it behaves:

- Skips files it already has, except the latest SMARD week and the last 2 weather days, which still change. Run it daily and it only fetches what is new
- Retries each request up to 3 times and waits 0.2 seconds between calls, to be polite to free services
- Keeps the responses unchanged. Parsing belongs in silver, so you can always replay from bronze

A 2-year backfill is about 1,300 SMARD files and 4,600 weather files. Start with `--weeks 4` to check it works before you run the backfill.

## Getting the files into Databricks

The files go into a Unity Catalog volume, and Auto Loader turns them into bronze tables.

1. **Create the catalog, schema and volume** in a SQL cell:

   ```sql
   CREATE CATALOG IF NOT EXISTS energy;
   CREATE SCHEMA IF NOT EXISTS energy.bronze;
   CREATE VOLUME IF NOT EXISTS energy.bronze.landing;
   ```
2. **Try downloading inside Databricks first.** Free Edition only allows some outbound sites, so this may be blocked. In a notebook cell, run `%pip install requests`, then the script with `--out /Volumes/energy/bronze/landing --weeks 4`. If you get a connection error, go to step 3.
3. **Otherwise download on your laptop and upload.** Run the script locally, install the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/), run `databricks auth login`, then:

   ```
   databricks fs cp -r ./landing dbfs:/Volumes/energy/bronze/landing --overwrite
   ```

   In phase 5 a scheduled GitHub Action does the same thing every morning.
4. **Load bronze with Auto Loader:**

   ```python
   from pyspark.sql.functions import col, current_timestamp, regexp_extract
   
   base = "/Volumes/energy/bronze/landing"
   (spark.readStream.format("cloudFiles")
       .option("cloudFiles.format", "json")
       .option("cloudFiles.schemaLocation", f"{base}/_schemas/smard")
       .load(f"{base}/smard/")
       .withColumn("_source_file", col("_metadata.file_path"))
       .withColumn("series", regexp_extract("_source_file", r"smard/([^/]+)/", 1))
       .withColumn("_ingested_at", current_timestamp())
       .writeStream
       .option("checkpointLocation", f"{base}/_checkpoints/smard")
       .trigger(availableNow=True)
       .toTable("energy.bronze.smard_raw"))
   ```

   Repeat with `weather/` into `energy.bronze.weather_raw`. `availableNow` processes only new files and then stops, which is what serverless compute supports.
5. **Check it:** `SELECT series, count(*) FROM energy.bronze.smard_raw GROUP BY series` should show 12 series with one row per weekly file.

## Licences and attribution

All of this data can be used in a public portfolio project as long as you credit the sources in the README and on the dashboard.

- **SMARD:** CC BY 4.0, credit “Bundesnetzagentur | SMARD.de”. SMARD says it is still examining the licensing of wholesale prices (the day-ahead price) in its HEDWIG proceedings. For a non-commercial portfolio that is fine to use with credit; do not redistribute bulk price files in your repo, and keep the `landing/` folder in `.gitignore`
- **DWD (directly or through Bright Sky):** CC BY 4.0, credit “Deutscher Wetterdienst”. Bright Sky itself is free for all purposes and passes on the DWD terms
- **Databricks Free Edition** is for non-commercial use only, which a portfolio project is

Suggested README line: *Data: Bundesnetzagentur | SMARD.de (CC BY 4.0); Deutscher Wetterdienst via Bright Sky (CC BY 4.0).*

## Sources

- [SMARD data usage terms](https://www.smard.de/en/datennutzung)
- [SMARD filter ids and regions (eta-nexus docs)](https://eta-nexus.readthedocs.io/en/latest/_sources/connections/smard.rst.txt)
- [SMARD price index, live](https://www.smard.de/app/chart_data/4169/DE-LU/index_hour.json)
- [Bright Sky](https://brightsky.dev/) and [its GitHub repo](https://github.com/jdemaeyer/brightsky)
- [DWD hourly observations folder](https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/hourly/)
- [DWD CDC terms of use](https://opendata.dwd.de/climate_environment/CDC/Terms_of_use.pdf)
- [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
