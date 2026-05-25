# Weather ETL Pipeline
An Apache Airflow pipeline that extracts 5-day weather forecast data from the OpenWeather API for five French cities, transforms it into a structured format, and loads it into a Delta table.

## Project Structure

<img width="700" alt="flowchart_openweather" src="https://github.com/user-attachments/assets/b510bdc7-c884-47df-8cc5-0be291fcad6d" />

## Extract
Calls the OpenWeather 5-day forecast API for Sartrouville, Paris, Lyon, Marseille, Toulouse. Returns 40 data points at 3-hour intervals covering temperature, humidity, pressure, wind, and precipitation probability.

## Transform
Flattens the raw API response into a list of structured records, selecting and renaming the relevant fields into a clean tabular format ready for storage.

## Load
Writes the transformed records into a Delta table for queryable, versioned storage.
