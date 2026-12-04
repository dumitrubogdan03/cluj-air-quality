# Cluj Air Quality

This project is a daily data pipeline on **Databricks** that collects the air quality (PM2.5, PM10) and the weather for **Cluj-Napoca** from Open-Meteo, cleans the data, aggregates it and predicts the PM2.5 for the next day. The forecast is compared with a naive forecast and with the forecast of **CAMS**, the european air quality model.

I made this project to learn how data is processed in Databricks, from the raw data to a table that can be used, and to see if the air pollution in Cluj can be predicted from the days before.

![Dashboard](docs/overview.png)

## Features

- Hourly PM2.5, PM10, temperature, humidity, wind and precipitation for Cluj, from January 2024 untill today
- Bronze, silver and gold Delta tables (medallion architecture)
- Cleaning with SQL and PySpark: duplicate hours, values outside of their range, missing values
- Daily averages and the average PM2.5 for every hour of the day
- Next day PM2.5 forecast with gradient boosting, tested on a time based split
- Every training saved in MLflow, with the parameters, the errors, the model and the importance of every variable
- Comparison of my forecast with the CAMS forecast and the naive forecast (tomorrow = today)
- Dashboard with the evolution of the pollution, the worst hours of the day and the forecasts
- Daily job that runs all the steps one after the other

## How It Works

1. **Ingest** - downloads the hourly data from the Open-Meteo API and saves the json files in a volume. The first run takes everything from 2024, the next runs only the last days.
2. **Bronze** - loads the new files in Delta tables, exactly as they came from the API.
3. **Silver** - keeps only the newest version of every hour, joins the air and the weather, turns the wrong values into NULL and fills the holes of maximum 3 hours.
4. **Gold** - aggregates the data by day (only the days with at least 18 hours of data) and by hour of the day, and saves the CAMS forecast for every day.
5. **Forecast** - trains a gradient boosting model on the past days and tests it on the last 20% of the days. The split is made by time, so the model never sees the future. The run is saved in MLflow.
6. **Compare** - for every day, puts together my forecast, the CAMS forecast, the naive forecast and the real value, and calculates the MAE of each.

The job runs every night at 1, so the previous day is complete and all the forecasts for the new day are made before the day starts. Open-Meteo does not keep the old CAMS forecasts, so the comparison with CAMS grows every day from the day the job started to run.

| Table | What it contains |
|---|---|
| `bronze_air`, `bronze_weather` | the raw hourly data, one row for every hour from every file |
| `silver_hourly` | the clean hourly data, air and weather together |
| `gold_daily` | one row for every day |
| `gold_hour_of_day` | the average PM2.5 for every hour, in the cold and in the warm months |
| `gold_cams_forecast` | the CAMS forecast for every day |
| `gold_forecast` | my forecast for the next day and the MAE of the model and of the naive forecast on the test days |
| `gold_feature_importance` | how much the model uses every variable |
| `gold_forecast_comparison` | my forecast, CAMS, naive and the real value for every day |

## Results

On the last 213 days, which the model did not see in training, the average error of my forecast is **1.62 µg/m³**, and the naive forecast (tomorrow = today) has **1.92 µg/m³**. So the model makes about 15% smaller errors.

In the cold months the air is the worst in the evening, at 21:00 the PM2.5 is almost 3 times higher than at 14:00, because of the heating of the houses. In the warm months it stays low all day.

![PM2.5 by hour of the day](docs/hour_of_day.png)

The variable the model uses the most is the maximum PM2.5 of the day, followed by the daily average. The weather matters less, because its effect is already seen in the pollution of the same day.

![Feature importance](docs/feature_importance.png)

## Programming Language and Tools

- **Languages:** Python, SQL
- **Tools:** Databricks, PySpark, Delta Lake, Unity Catalog, MLflow, scikit-learn, pandas, AI/BI Dashboards

## How to Run

1. Create a free account on [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
2. In the workspace, create a Git folder from this repository.
3. Run `create_schema.py` once. It creates the `workspace.air_quality` schema and the volume for the raw files.
4. Create the daily job, with the code taken directly from this repository, from `databricks.yml` (Deploy button in the Git folder) or by hand in Jobs & Pipelines: six Python script tasks, `ingest.py`, `bronze.py`, `silver.py`, `gold.py`, `forecast.py` and `compare.py`, one after the other, every day at 01:00.
5. Start the job once with **Run now**.
6. Import the dashboard from `dashboards/cluj_air_quality.lvdash.json` (Dashboards → Import dashboard from file).

In the Free Edition the internet access is limited, so the API can be blocked. In this case the data can be downloaded on the laptop and uploaded in the volume (Catalog → workspace → air_quality → raw → Upload), and the rest of the pipeline works the same:

```bash
pip install requests
python ingest.py raw
```

## Limitations

The values from Open-Meteo are not measured by stations, they come from the CAMS model. So the "real" value is also from CAMS, and this gives CAMS a small advantage in the comparison.

## Data

Air quality data from the [CAMS European air quality forecasts](https://atmosphere.copernicus.eu/) through the [Open-Meteo Air Quality API](https://open-meteo.com/en/docs/air-quality-api), weather data from [Open-Meteo](https://open-meteo.com/) (CC BY 4.0).
