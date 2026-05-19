from airflow.models import Variable
from include.hooks.openweather_hook import OpenWeatherHook
from deltalake.writer import write_deltalake
import pandas as pd

def extract() -> list[dict]:
    """Make an API call for 5 French cities to OpenWeather"""
    city_list = ["Sartrouville", "Paris", "Lyon", "Marseille", "Toulouse"]

    responses: list = []
    for c in city_list:
        ow_hook = OpenWeatherHook(
            api_key=Variable.get("openweather-api"),
            city=c,
            country_code="FR"
        )
        responses.append(ow_hook.get_forecast())

    return responses

def transform(ti):
    """"Process the forecast response from OpenWeather for the given cities"""
    fc_dict = ti.xcom_pull(task_ids="extract")
    fc_df = pd.json_normalize(fc_dict)

    # Since the actual forecast data is inside 'list', let's normalize it
    fc_list = pd.json_normalize(
        fc_dict,
        record_path="list",
        meta=[["city", "name"]]
    )

    # Just select the ones needed
    fc_clean = fc_list[[
        "city.name",
        "dt_txt",
        "main.temp",
        "main.feels_like",
        "main.temp_min",
        "main.temp_max",
        "main.humidity",
        "main.pressure",
        "wind.speed",
        "wind.deg",
        "wind.gust",
        "clouds.all",
        "visibility",
        "pop",
        "rain.3h",
    ]]

    # Transformations
    fc_clean["dt_txt"] = pd.to_datetime(fc_clean["dt_txt"])
    fc_clean["date"] = fc_clean["dt_txt"].dt.date
    fc_clean["hour"] = fc_clean["dt_txt"].dt.hour
    fc_clean["day_of_week"] = fc_clean["dt_txt"].dt.day_name()
    fc_clean["rain.3h"] = fc_clean["rain.3h"].fillna(0)

    # Rename the columns
    fc_clean = fc_clean.rename({
        "city.name": "city",
        "main.temp": "temp",
        "main.feels_like": "temp_feels_like",
        "main.temp_min": "temp_min",
        "main.temp_max": "temp_max",
        "main.humidity": "humidity",
        "main.pressure": "pressure",
        "wind.speed": "wind_speed",
        "wind.deg": "wind_deg",
        "wind.gust": "wind_gust",
        "clouds.all": "cloud_cover",
        "rain.3h": "rain_3h",
        "pop": "precip_probability",
    }, axis=1)

    return fc_clean

def load(ti):
    fc_clean = ti.xcom_pull(task_ids="transform")
    # Write the forecast data as a delta table
    write_deltalake(
        "/opt/airflow/data/weather_silver",
        fc_clean,
        mode="overwrite"  # or "append" if you want to keep history
    )