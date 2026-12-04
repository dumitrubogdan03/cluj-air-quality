# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Compare
# MAGIC Compares, for the same days, my forecast, the CAMS forecast and the naive forecast with what really was.

# COMMAND ----------

from config import DB

# COMMAND ----------

# all the forecasts are made before the day starts, so the comparison is fair
# naive = the average of the day before
spark.sql(f"""
    CREATE OR REPLACE TABLE {DB}.gold_forecast_comparison AS
    SELECT f.forecast_for AS day,
           d.pm2_5_avg AS actual,
           f.pm2_5_predicted AS model,
           c.pm2_5_cams AS cams,
           p.pm2_5_avg AS naive
    FROM {DB}.gold_forecast f
    JOIN {DB}.gold_daily d ON d.day = f.forecast_for
    JOIN {DB}.gold_cams_forecast c ON c.day = f.forecast_for
    JOIN {DB}.gold_daily p ON p.day = date_sub(f.forecast_for, 1)
""")

summary = spark.sql(f"""
    SELECT COUNT(*) AS days,
           ROUND(AVG(ABS(model - actual)), 2) AS mae_model,
           ROUND(AVG(ABS(cams - actual)), 2) AS mae_cams,
           ROUND(AVG(ABS(naive - actual)), 2) AS mae_naive
    FROM {DB}.gold_forecast_comparison
""")

if summary.first().days == 0:
    print("no days to compare yet, the comparison starts after the job runs for a few days")
else:
    display(summary)
