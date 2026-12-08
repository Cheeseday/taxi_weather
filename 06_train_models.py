import pandas as pd
import mlflow

from sklearn.dummy import DummyRegressor
from sklearn.linear_model import LinearRegression
from sklearn.ensemble import GradientBoostingRegressor
from sklearn.metrics import mean_absolute_error, root_mean_squared_error

df = pd.read_csv("findings/hourly_summary.csv", parse_dates=["pickup_hour"])
df["hour"] = df["pickup_hour"].dt.hour
df["day_of_week"] = df["pickup_hour"].dt.day_of_week   # Monday = 0
df["is_weekend"] = (df["day_of_week"] >= 5).astype(int)

FEATURES = ["hour", "day_of_week", "is_weekend", "temperature", "precipitation"]
TARGET = "trips_amount_hourly"
SPLIT_DATE = "2024-10-01"

# Split by date, not with train_test_split: a random split would put
# October–December hours into training, so the model would learn from the future.
train = df[df["pickup_hour"] < SPLIT_DATE]
test = df[df["pickup_hour"] >= SPLIT_DATE]
print(len(train), len(test))   # expect 6575 2208

X_train, y_train = train[FEATURES], train[TARGET]
X_test, y_test = test[FEATURES], test[TARGET]

mlflow.set_tracking_uri("http://127.0.0.1:5000")
mlflow.set_experiment("nyc-taxi-hourly-demand")
mlflow.sklearn.autolog()

def train_and_log(model, run_name):
    with mlflow.start_run(run_name=run_name):
        model.fit(X_train, y_train)
        y_pred = model.predict(X_test)
        mae = mean_absolute_error(y_test, y_pred)
        rmse = root_mean_squared_error(y_test, y_pred)

        # autolog's metrics come from the training data the model has already seen.
        # Only these scores show how it does on hours it has never seen.
        mlflow.log_metric("test_mae", mae)
        mlflow.log_metric("test_rmse", rmse)
        mlflow.log_param("split_date", SPLIT_DATE)
        mlflow.log_param("features", ", ".join(FEATURES))

train_and_log(DummyRegressor(strategy="mean"), "baseline-mean")
train_and_log(LinearRegression(), "linear-regression")
train_and_log(GradientBoostingRegressor(random_state=42), "gradient-boosting")

