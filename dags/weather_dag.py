from airflow import DAG
from datetime import timedelta, datetime
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator
import pandas as pd
import json
import os

API_KEY = os.environ.get("OPENWEATHER_API_KEY")
CITY = "London"
BUCKET = "weather-etl-london"

endpoint = f"data/2.5/weather?q={CITY}&appid={API_KEY}"

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2023, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2)
}

def kelvin_to_fahrenheit(temp_in_kelvin):
    temp_in_fahrenheit = (temp_in_kelvin - 273.15) * (9/5) + 32
    return temp_in_fahrenheit

def transform_load_data(task_instance):
    data = task_instance.xcom_pull(task_ids="extract_weather_data")

    city = data["name"]
    description = data["weather"][0]["description"]
    temp_f = kelvin_to_fahrenheit(data["main"]["temp"])
    pressure = data["main"]["pressure"]
    humidity = data["main"]["humidity"]
    wind = data["wind"]["speed"]
    time = datetime.utcfromtimestamp(data["dt"] + data["timezone"])

    transformed_data = {
        "City": city,
        "Description": description,
        "Temperature (F)": temp_f,
        "Pressure": pressure,
        "Humidity": humidity,
        "Wind Speed": wind,
        "Time of Record": time,
    }

    df = pd.DataFrame([transformed_data])

    dt_string = "current_weather_data_london" + datetime.now().strftime("%d%m%Y%H%M%S")
    df.to_parquet(f"s3://{BUCKET}/{dt_string}.parquet", index=False)


with DAG("weather_dag",
         default_args=default_args,
         schedule="@hourly",
         catchup=False) as dag:

    is_weather_api_available = HttpSensor(
        task_id="is_weather_api_available",
        endpoint=endpoint,
        http_conn_id="weather_map_api"
    )

    extract_weather_data = HttpOperator(
        task_id="extract_weather_data",
        http_conn_id="weather_map_api",
        endpoint=endpoint,
        method="GET",
        response_filter=lambda r: json.loads(r.text),
        log_response=True,
    )

    transform_load_weather_data = PythonOperator(
        task_id="transform_load_weather_data",
        python_callable=transform_load_data,
    )

    is_weather_api_available >> extract_weather_data >> transform_load_weather_data
