# predicts the average PM2.5 of the next day with gradient boosting, and checks if it is better than a naive forecast (tomorrow = today)
# every training is saved in mlflow, with the parameters, the errors and the model
from datetime import timedelta

import mlflow
import mlflow.sklearn
import pandas as pd
from pyspark.sql import SparkSession
from sklearn.ensemble import GradientBoostingRegressor
from sklearn.metrics import mean_absolute_error

DB = "workspace.air_quality"
TEST_FRACTION = 0.2  # the last 20% of the days are used to test the forecast

spark = SparkSession.builder.getOrCreate()

# what is known at the end of a day, used to predict the next day
FEATURES = ["pm2_5_avg", "pm2_5_max", "pm10_avg", "pm2_5_7d", "temperature_avg", "humidity_avg",
            "wind_avg", "precipitation_sum", "weekday", "month"]
PARAMS = {"n_estimators": 200, "learning_rate": 0.05, "max_depth": 3, "random_state": 0}

# the runs are saved in an experiment in my user folder (not with the same name as the git folder, there can't be two with the same name)
user = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{user}/cluj-air-quality-forecast")

df = spark.table(f"{DB}.gold_daily").orderBy("day").toPandas()
df["day"] = pd.to_datetime(df["day"])
df["pm2_5_7d"] = df["pm2_5_avg"].rolling(7).mean()  # average of the last 7 days
df["weekday"] = df["day"].dt.dayofweek.astype(float)  # float, so mlflow does not complain about integer columns
df["month"] = df["day"].dt.month.astype(float)

# the target is the average PM2.5 of the next day
# if a day is missing, the next row is not tomorrow anymore, so those rows are not used
df["target"] = df["pm2_5_avg"].shift(-1)
next_day_ok = (df["day"].shift(-1) - df["day"]).dt.days == 1
rows = df[next_day_ok].dropna(subset=FEATURES + ["target"])

# time based split: the model is trained on the past and tested on the last days
# a random split would let the model see the future, and the result would look better than it is
split = int(len(rows) * (1 - TEST_FRACTION))
train, test = rows.iloc[:split], rows.iloc[split:]

with mlflow.start_run(run_name="next_day_pm2_5"):
    model = GradientBoostingRegressor(**PARAMS)
    model.fit(train[FEATURES], train["target"])

    mae_model = mean_absolute_error(test["target"], model.predict(test[FEATURES]))
    mae_naive = mean_absolute_error(test["target"], test["pm2_5_avg"])  # naive: tomorrow will be like today
    print(f"test days: {len(test)}  |  MAE model: {mae_model:.2f}  |  MAE naive: {mae_naive:.2f} µg/m³")

    mlflow.log_params(PARAMS)
    mlflow.log_params({"train_days": len(train), "test_days": len(test),
                       "first_test_day": str(test["day"].iloc[0].date())})
    mlflow.log_metrics({"mae_model": mae_model, "mae_naive": mae_naive})

    # which variables the model used the most, to see what makes the pollution go up or down
    importance = (pd.DataFrame({"feature": FEATURES, "importance": model.feature_importances_})
                  .sort_values("importance", ascending=False))
    mlflow.log_table(importance, "feature_importance.json")
    spark.createDataFrame(importance).write.mode("overwrite").saveAsTable(f"{DB}.gold_feature_importance")
    print(importance.to_string(index=False))

    # for the real forecast the model is trained again on all the days, then it predicts tomorrow from the last day
    model.fit(rows[FEATURES], rows["target"])
    mlflow.sklearn.log_model(model, name="model", input_example=rows[FEATURES].head(3))

    last = df.dropna(subset=FEATURES).iloc[[-1]]
    prediction = float(model.predict(last[FEATURES])[0])
    forecast_for = (last["day"].iloc[0] + timedelta(days=1)).date()
    mlflow.log_metric("pm2_5_predicted", prediction)

# if the job runs twice in the same day, the old forecast for that day is deleted, so there is only one
table_name = f"{DB}.gold_forecast"
if spark.catalog.tableExists(table_name):
    spark.sql(f"DELETE FROM {table_name} WHERE forecast_for = DATE'{forecast_for}'")

forecast = pd.DataFrame([{
    "forecast_for": forecast_for,
    "pm2_5_predicted": round(prediction, 2),
    "mae_model": round(mae_model, 2),
    "mae_naive": round(mae_naive, 2),
}])
spark.createDataFrame(forecast).write.mode("append").saveAsTable(table_name)
print(forecast.to_string(index=False))
