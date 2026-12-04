# loads every new json file from the volume into a Delta table, exactly as it came from the api, one row for every hour
import json
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

DB = "workspace.air_quality"
RAW_PATH = "/Volumes/workspace/air_quality/raw"
SOURCES = {
    "air": ["pm10", "pm2_5"],
    "weather": ["temperature_2m", "relative_humidity_2m", "wind_speed_10m", "precipitation"],
}

spark = SparkSession.builder.getOrCreate()


def loaded_files(table_name):
    # the names of the files that are already in the table_name, so a file is not loaded twice
    if not spark.catalog.tableExists(table_name):
        return set()
    return {row.source_file for row in spark.table(table_name).select("source_file").distinct().collect()}


def to_rows(hourly, variables):
    # the api gives one list for each variable, they are put together so every hour becomes a row
    # the numbers are turned into float, because the api sometimes sends 3 instead of 3.0
    columns = [hourly["time"]] + [[None if v is None else float(v) for v in hourly[name]] for name in variables]
    return list(zip(*columns))


for source, variables in SOURCES.items():
    table_name = f"{DB}.bronze_{source}"
    schema = StructType([StructField("time", StringType())] + [StructField(v, DoubleType()) for v in variables])
    done = loaded_files(table_name)

    for name in sorted(os.listdir(RAW_PATH)):
        if not name.startswith(source + "_") or name in done:
            continue
        with open(os.path.join(RAW_PATH, name)) as f:
            hourly = json.load(f)["hourly"]

        df = (spark.createDataFrame(to_rows(hourly, variables), schema)
              .withColumn("time", F.to_timestamp("time"))
              .withColumn("source_file", F.lit(name))
              .withColumn("ingested_at", F.current_timestamp()))
        df.write.mode("append").saveAsTable(table_name)
        print(name, "->", table_name, df.count(), "rows")
