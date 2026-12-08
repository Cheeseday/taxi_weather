import mlflow
import pandas as pd

mlflow.set_tracking_uri("http://127.0.0.1:5000")
model = mlflow.pyfunc.load_model("models:/nyc-taxi-hourly-demand@champion")

sample = pd.DataFrame({
    "hour": [18, 18, 4],
    "day_of_week": [4, 4, 4],          # Friday
    "is_weekend": [0, 0, 0],
    "temperature": [10.0, 10.0, 10.0],
    "precipitation": [0.0, 3.0, 0.0],  # dry, rain, dry
}).astype({"hour": "int32", "day_of_week": "int32"})
print(model.predict(sample))