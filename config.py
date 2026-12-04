# all the settings of the project are here, so if something changes it is changed in one place
LATITUDE = 46.77  # Cluj-Napoca
LONGITUDE = 23.59
TIMEZONE = "Europe/Bucharest"

# open-meteo has one api for the air quality and one for the weather
AIR_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
WEATHER_URL = "https://historical-forecast-api.open-meteo.com/v1/forecast"
AIR_VARIABLES = ["pm10", "pm2_5"]
WEATHER_VARIABLES = ["temperature_2m", "relative_humidity_2m", "wind_speed_10m", "precipitation"]

FIRST_DAY = "2024-01-01"  # the first run downloads everything from this day (backfill)
DAYS_BACK = 2  # every daily run downloads the last 2 days again, because the newest hours are corected later by the api

# unity catalog names (in databricks free edition the catalog is called workspace)
CATALOG = "workspace"
SCHEMA = "air_quality"
DB = f"{CATALOG}.{SCHEMA}"
RAW_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw"  # the volume where the json files from the api are saved

# a value outside of its range is a wrong measurement, so it is treated as missing
RANGES = {
    "pm2_5": (0, 500),
    "pm10": (0, 1000),
    "temperature_2m": (-40, 50),
    "relative_humidity_2m": (0, 100),
    "wind_speed_10m": (0, 200),
    "precipitation": (0, 200),
}
MAX_GAP_HOURS = 3  # a hole of maximum 3 hours is filled with the last known value, a bigger one stays empty
MIN_HOURS_PER_DAY = 18  # a day with less hours than this is not used, the average would not be correct

TEST_FRACTION = 0.2  # the last 20% of the days are used to test the forecast
