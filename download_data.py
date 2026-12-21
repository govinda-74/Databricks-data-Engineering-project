"""Download real German energy and weather data into a local landing folder.

Sources (no API key needed):
  - SMARD (Bundesnetzagentur): hourly day-ahead price and generation by source
  - Bright Sky (DWD data): hourly weather for a few German cities

Usage:
  pip install requests
  python download_data.py --weeks 4            # last 4 weeks, for a first test
  python download_data.py --weeks 110          # about 2 years of history (backfill)

Output (raw files, untouched, ready for Auto Loader):
  landing/smard/<series>/<week_start_ms>.json
  landing/weather/<city>/<YYYY-MM-DD>.json
"""
import argparse
import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

SMARD_BASE = "https://www.smard.de/app/chart_data"
SMARD_SERIES = {  # name: (filter id, region)
    "price_day_ahead": (4169, "DE-LU"),
    "solar": (4068, "DE"),
    "wind_onshore": (4067, "DE"),
    "wind_offshore": (1225, "DE"),
    "lignite": (1223, "DE"),
    "hard_coal": (4069, "DE"),
    "natural_gas": (4071, "DE"),
    "biomass": (4066, "DE"),
    "hydro": (1226, "DE"),
    "other_renewable": (1228, "DE"),
    "other_conventional": (1227, "DE"),
    "pumped_storage": (4070, "DE"),
}

BRIGHTSKY_URL = "https://api.brightsky.dev/weather"
CITIES = {  # name: (lat, lon)
    "berlin": (52.52, 13.40),
    "hamburg": (53.55, 9.99),
    "munich": (48.14, 11.58),
    "frankfurt": (50.11, 8.68),
    "cologne": (50.94, 6.96),
    "emden": (53.37, 7.21),
}

SESSION = requests.Session()
SESSION.headers["User-Agent"] = "energy-portfolio-pipeline/0.1"


def get_json(url, params=None):
    for attempt in range(3):
        resp = SESSION.get(url, params=params, timeout=60)
        if resp.status_code == 200:
            return resp.json()
        time.sleep(2 ** attempt)
    resp.raise_for_status()


def download_smard(out: Path, weeks: int):
    for name, (fid, region) in SMARD_SERIES.items():
        index = get_json(f"{SMARD_BASE}/{fid}/{region}/index_hour.json")
        for ts in index["timestamps"][-weeks:]:
            target = out / "smard" / name / f"{ts}.json"
            is_latest = ts == index["timestamps"][-1]
            if target.exists() and not is_latest:  # old weeks are complete; refresh only the latest
                continue
            data = get_json(f"{SMARD_BASE}/{fid}/{region}/{fid}_{region}_hour_{ts}.json")
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(json.dumps(data))
            time.sleep(0.2)
        print(f"smard {name}: done")


def download_weather(out: Path, days: int):
    today = datetime.now(timezone.utc).date()
    for city, (lat, lon) in CITIES.items():
        for i in range(days, 0, -1):
            day = today - timedelta(days=i)
            target = out / "weather" / city / f"{day.isoformat()}.json"
            if target.exists() and i > 2:  # re-fetch the last 2 days, they may still change
                continue
            data = get_json(BRIGHTSKY_URL, {
                "lat": lat, "lon": lon,
                "date": day.isoformat(),
                "last_date": (day + timedelta(days=1)).isoformat(),
                "tz": "UTC",
            })
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(json.dumps(data))
            time.sleep(0.2)
        print(f"weather {city}: done")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--weeks", type=int, default=4, help="how many weeks back to download")
    parser.add_argument("--out", default="landing", help="output folder")
    args = parser.parse_args()
    out = Path(args.out)
    download_smard(out, args.weeks)
    download_weather(out, args.weeks * 7)
