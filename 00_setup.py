# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Setup
# MAGIC Creates the schema and the volume for the raw files. It only needs to be run once.

# COMMAND ----------

from config import DB

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DB}")
# the volume is a folder inside unity catalog, here the json files from the api are saved
spark.sql(f"CREATE VOLUME IF NOT EXISTS {DB}.raw")
print("ready:", DB)
