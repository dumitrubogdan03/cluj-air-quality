# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Bronze
# MAGIC Loads every new json file from the volume into a Delta table, exactly as it came from the api, one row for every hour.

# COMMAND ----------

import json
import os

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

from config import DB, RAW_PATH, AIR_VARIABLES, WEATHER_VARIABLES

SOURCES = {"air": AIR_VARIABLES, "weather": WEATHER_VARIABLES}


def loaded_files(table):
    # the names of the files that are already in the table, so a file is not loaded twice
    if not spark.catalog.tableExists(table):
        return set()
    return {row.source_file for row in spark.table(table).select("source_file").distinct().collect()}


def to_rows(hourly, variables):
    # the api gives one list for each variable, they are put together so every hour becomes a row
    # the numbers are turned into float, because the api sometimes sends 3 instead of 3.0
    columns = [hourly["time"]] + [[None if v is None else float(v) for v in hourly[name]] for name in variables]
    return list(zip(*columns))

# COMMAND ----------

for source, variables in SOURCES.items():
    table = f"{DB}.bronze_{source}"
    schema = StructType([StructField("time", StringType())] + [StructField(v, DoubleType()) for v in variables])
    done = loaded_files(table)

    for name in sorted(os.listdir(RAW_PATH)):
        if not name.startswith(source + "_") or name in done:
            continue
        with open(os.path.join(RAW_PATH, name)) as f:
            hourly = json.load(f)["hourly"]

        df = (spark.createDataFrame(to_rows(hourly, variables), schema)
              .withColumn("time", F.to_timestamp("time"))
              .withColumn("source_file", F.lit(name))
              .withColumn("ingested_at", F.current_timestamp()))
        df.write.mode("append").saveAsTable(table)
        print(name, "->", table, df.count(), "rows")
