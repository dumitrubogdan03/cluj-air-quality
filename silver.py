# cleans the data: removes the duplicate hours, puts the air and the weather in the same table,
# removes the wrong values and fills the small holes
from pyspark.sql import SparkSession

DB = "workspace.air_quality"
TIMEZONE = "Europe/Bucharest"

# a value outside of its range is a wrong measurement, so it is treated as missing
RANGES = {
    "pm2_5": (0, 500),
    "pm10": (0, 1000),
    "temperature_2m": (-40, 50),
    "relative_humidity_2m": (0, 100),
    "wind_speed_10m": (0, 200),
    "precipitation": (0, 200),
}
MAX_GAP_HOURS = 3  # a hole of maximum 3 hours is filled with the last known value

spark = SparkSession.builder.getOrCreate()
VARIABLES = list(RANGES)

# 1. duplicates
# every daily run downloads the last days again, so the same hour is in more files
# only the newest version of every hour is kept, since the api corects the latest hours later
for source in ["air", "weather"]:
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW {source}_latest AS
        SELECT * EXCEPT (rn) FROM (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY time ORDER BY ingested_at DESC) AS rn
            FROM {DB}.bronze_{source}
        )
        WHERE rn = 1
    """)

# the air and the weather are joined on the hour
# the hours from the future are removed, because for them the api gives only a forecast
spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW joined AS
    SELECT a.time, a.pm10, a.pm2_5, w.temperature_2m, w.relative_humidity_2m, w.wind_speed_10m, w.precipitation
    FROM air_latest a
    LEFT JOIN weather_latest w ON a.time = w.time
    WHERE a.time <= from_utc_timestamp(current_timestamp(), '{TIMEZONE}')
""")

# 2. range checks
# a value outside of its range is a wrong measurement, so it becomes NULL
wrong = " + ".join(f"SUM(CASE WHEN {v} NOT BETWEEN {low} AND {high} THEN 1 ELSE 0 END)" for v, (low, high) in RANGES.items())
print("values out of range:", spark.sql(f"SELECT {wrong} AS n FROM joined").first().n)

checks = ", ".join(f"CASE WHEN {v} BETWEEN {low} AND {high} THEN {v} END AS {v}" for v, (low, high) in RANGES.items())
spark.sql(f"CREATE OR REPLACE TEMP VIEW checked AS SELECT time, {checks} FROM joined")

# 3. missing values
# a missing hour takes the last value from the previous MAX_GAP_HOURS hours (the air does not change much in 3 hours)
# if the hole is longer, the hours after that stay NULL, so the daily averages dont use invented values
fills = ", ".join(
    f"last(c.{v}, true) OVER (ORDER BY c.time ROWS BETWEEN {MAX_GAP_HOURS} PRECEDING AND CURRENT ROW) AS {v}"
    for v in VARIABLES)
spark.sql(f"""
    CREATE OR REPLACE TABLE {DB}.silver_hourly AS
    SELECT c.time, {fills},
           c.pm2_5 IS NULL AS pm2_5_was_missing
    FROM checked c
""")

spark.sql(f"""
    SELECT COUNT(*) AS hours,
           SUM(CASE WHEN pm2_5_was_missing THEN 1 ELSE 0 END) AS pm2_5_missing,
           SUM(CASE WHEN pm2_5 IS NULL THEN 1 ELSE 0 END) AS pm2_5_still_missing
    FROM {DB}.silver_hourly
""").show()
