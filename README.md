# Weather ETL Pipeline
An Apache Airflow pipeline that extracts 5-day weather forecast data from the OpenWeather API for five French cities, transforms it into a structured format, and loads it into a Delta table.

## Project Structure

```
airflow/
├── dags/
│   └── weather_etl.py                   # DAG definition
├── include/
│   ├── hooks/
│   │   └── openweather_hook.py          # OpenWeather API connection
│   └── etl/
│       └── openweather_etl_functions.py # Extract, transform, load logic
├── logs/
├── plugins/
├── config/
├── docker-compose.yaml
├── Dockerfile
├── requirements.txt
└── .env
```

## Extract
Calls the OpenWeather 5-day forecast API for Sartrouville, Paris, Lyon, Marseille, Toulouse. Returns 40 data points at 3-hour intervals covering temperature, humidity, pressure, wind, and precipitation probability.

## Transform
Flattens the raw API response into a list of structured records, selecting and renaming the relevant fields into a clean tabular format ready for storage.

## Load
Writes the transformed records into a Delta table for queryable, versioned storage.
