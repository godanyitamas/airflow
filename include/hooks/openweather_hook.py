import requests
from airflow.hooks.base import BaseHook


class OpenWeatherHook(BaseHook):
    """
    Hook to interact with the OpenWeather 5-day forecast API.
    Fetches forecast data in 3-hour intervals for a given city.
    """

    BASE_URL = "https://api.openweathermap.org/data/2.5/forecast"

    def __init__(self, api_key: str, city: str, country_code: str = "FR"):
        super().__init__()
        self.api_key = api_key
        self.city = city
        self.country_code = country_code

    def get_forecast(self) -> dict:
        """
        Fetches 5-day forecast with 3-hour intervals.
        Returns the full raw JSON response from the API.
        """
        self.log.info(f"Fetching forecast for {self.city},{self.country_code}")

        response = requests.get(
            self.BASE_URL,
            params={
                "q": f"{self.city},{self.country_code}",
                "appid": self.api_key,
                "units": "metric",   # Celsius
                "cnt": 40            # 40 x 3h = 5 days
            }
        )

        response.raise_for_status()
        data = response.json()

        self.log.info(f"Successfully fetched {len(data['list'])} forecast entries")
        return data