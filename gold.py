# aggregates the clean hourly data by day and by hour of the day, and saves the CAMS forecast for every day
from pyspark.sql import SparkSession

DB = "workspace.air_quality"
MIN_HOURS_PER_DAY = 18  # a day with less hours than this is not used, the average would not be correct

spark = SparkSession.builder.getOrCreate()

# one row for every day, the day is used only if it has enough hours with data
spark.sql(f"""
    CREATE OR REPLACE TABLE {DB}.gold_daily AS
    SELECT DATE(time) AS day,
           ROUND(AVG(pm2_5), 2) AS pm2_5_avg,
           ROUND(MAX(pm2_5), 2) AS pm2_5_max,
           ROUND(AVG(pm10), 2) AS pm10_avg,
           ROUND(AVG(temperature_2m), 1) AS temperature_avg,
           ROUND(AVG(relative_humidity_2m), 1) AS humidity_avg,
           ROUND(AVG(wind_speed_10m), 1) AS wind_avg,
           ROUND(SUM(precipitation), 1) AS precipitation_sum,
           COUNT(pm2_5) AS hours_with_data
    FROM {DB}.silver_hourly
    GROUP BY DATE(time)
    HAVING COUNT(pm2_5) >= {MIN_HOURS_PER_DAY}
""")

# the average PM2.5 for every hour of the day, in the cold months and in the warm ones
# this shows when the air is the worst during the day (heating in the evening, traffic in the morning)
spark.sql(f"""
    CREATE OR REPLACE TABLE {DB}.gold_hour_of_day AS
    SELECT HOUR(time) AS hour,
           ROUND(AVG(CASE WHEN MONTH(time) IN (11, 12, 1, 2, 3) THEN pm2_5 END), 2) AS pm2_5_cold_months,
           ROUND(AVG(CASE WHEN MONTH(time) BETWEEN 4 AND 10 THEN pm2_5 END), 2) AS pm2_5_warm_months
    FROM {DB}.silver_hourly
    GROUP BY HOUR(time)
    ORDER BY hour
""")
spark.table(f"{DB}.gold_hour_of_day").show(24)

# the forecast of CAMS (the european model behind the api), to compare it with my model
# the job runs at 1 at night, so the file downloaded on a day has, for that day, only the CAMS forecast,
# made before the day started. the day of the download is taken from the file name (air_<start>_<end>_<yyyymmdd-hhmmss>.json)
# open-meteo does not keep the old forecasts, so this table only grows from the day the job started to run
spark.sql(f"""
    CREATE OR REPLACE TABLE {DB}.gold_cams_forecast AS
    WITH runs AS (
        SELECT to_date(substr(split(source_file, '_')[3], 1, 8), 'yyyyMMdd') AS run_day, time, pm2_5
        FROM {DB}.bronze_air
    )
    SELECT run_day AS day,
           ROUND(AVG(pm2_5), 2) AS pm2_5_cams,
           COUNT(pm2_5) AS hours
    FROM runs
    WHERE DATE(time) = run_day
    GROUP BY run_day
    HAVING COUNT(pm2_5) >= {MIN_HOURS_PER_DAY}
""")
