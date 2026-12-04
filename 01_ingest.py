# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Ingest
# MAGIC Downloads the air quality and the weather data for Cluj from Open-Meteo and saves the raw json files in the volume.

# COMMAND ----------

import requests

import fetch_raw

# the first run downloads all the history, the next ones only the last days
# in databricks free edition the internet access is limited, so if the api cant be reached the job does not stop,
# the files can be downloaded on the laptop and uploaded in the volume (see the README)
try:
    fetch_raw.main()
except requests.exceptions.RequestException as e:
    print("open-meteo could not be reached, only the files that are already in the volume will be used")
    print(e)
