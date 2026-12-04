# downloads the air quality and the weather for Cluj from open-meteo and saves the raw json files in the volume
import json
import os
import sys
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import requests

LATITUDE = 46.77  # Cluj-Napoca
LONGITUDE = 23.59
TIMEZONE = "Europe/Bucharest"

# open-meteo has one api for the air quality and one for the weather
AIR_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
WEATHER_URL = "https://historical-forecast-api.open-meteo.com/v1/forecast"
AIR_VARIABLES = ["pm10", "pm2_5"]
WEATHER_VARIABLES = ["temperature_2m", "relative_humidity_2m", "wind_speed_10m", "precipitation"]

FIRST_DAY = "2024-01-01"  # the first run downloads everything from this day (backfill)
DAYS_BACK = 2  # every run downloads the last 2 days again, because the newest hours are corected later by the api
RAW_PATH = "/Volumes/workspace/air_quality/raw"  # the volume where the json files from the api are saved


def download(url, variables, start, end):
    # one request gives every hour between start and end, one list for each variable
    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "hourly": ",".join(variables),
        "start_date": start,
        "end_date": end,
        "timezone": TIMEZONE,
    }
    response = requests.get(url, params=params, timeout=60)
    response.raise_for_status()  # stops here if the api returns an error
    return response.json()


def last_day(folder):
    # the last day that is already downloaded, taken from the file names (air_<start>_<end>_<time>.json)
    if not os.path.exists(folder):
        return None
    days = [date.fromisoformat(name.split("_")[2]) for name in os.listdir(folder) if name.endswith(".json")]
    return max(days) if days else None


def main(folder):
    # at the first run nothing is downloaded, so all the history from FIRST_DAY is taken
    # after that, only the days from the last file untill today (plus DAYS_BACK, because the api corects the newest hours)
    # the databricks servers are in UTC, so the time is taken for Romania, otherwise at 1 at night it would still be yesterday
    now = datetime.now(ZoneInfo(TIMEZONE))
    end = now.date()
    last = last_day(folder)
    start = date.fromisoformat(FIRST_DAY) if last is None else last - timedelta(days=DAYS_BACK)

    os.makedirs(folder, exist_ok=True)
    stamp = now.strftime("%Y%m%d-%H%M%S")  # so two runs in the same day dont overwrite each other

    for source, url, variables in [("air", AIR_URL, AIR_VARIABLES), ("weather", WEATHER_URL, WEATHER_VARIABLES)]:
        data = download(url, variables, start.isoformat(), end.isoformat())
        path = os.path.join(folder, f"{source}_{start}_{end}_{stamp}.json")
        with open(path, "w") as f:
            json.dump(data, f)
        print("saved", path, len(data["hourly"]["time"]), "hours")


if __name__ == "__main__":
    # in databricks it saves in the volume, on the laptop it can be run with: python ingest.py raw
    # when the file is run from the databricks editor, it gets an argument like -f, so that one is ignored
    folder = sys.argv[1] if len(sys.argv) > 1 and not sys.argv[1].startswith("-") else RAW_PATH
    try:
        main(folder)
    except requests.exceptions.RequestException as e:
        # in databricks free edition the internet access is limited, so if the api cant be reached the job does not stop,
        # the files can be downloaded on the laptop and uploaded in the volume (see the README)
        print("open-meteo could not be reached, only the files that are already in the volume will be used")
        print(e)
