# creates the schema and the volume for the raw files, it only needs to be run once
from pyspark.sql import SparkSession

from config import DB

spark = SparkSession.builder.getOrCreate()

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DB}")
# the volume is a folder inside unity catalog, here the json files from the api are saved
spark.sql(f"CREATE VOLUME IF NOT EXISTS {DB}.raw")
print("ready:", DB)
