import functions_framework
from google.cloud import storage
from datetime import datetime
import openmeteo_requests
import pandas as pd
import requests_cache
from retry_requests import retry


storage_client = storage.Client()

BUCKET_NAME = "prod_raw_public_data"


@functions_framework.http
def save_meteo_api_to_gcs():
	try:
		# Setup the Open-Meteo API client with cache and retry on error
		cache_session = requests_cache.CachedSession('.cache', expire_after = 3600)
		retry_session = retry(cache_session, retries = 5, backoff_factor = 0.2)
		openmeteo = openmeteo_requests.Client(session = retry_session)

		# Make sure all required weather variables are listed here
		# The order of variables in hourly or daily is important to assign them correctly below
		url = "https://api.open-meteo.com/v1/forecast"
		params = {
			"latitude": 50.7801,
			"longitude": 18.9639,
			"daily": ["sunrise", "sunset", "sunshine_duration", "shortwave_radiation_sum"],
			"hourly": ["temperature_2m", "cloud_cover", "cloud_cover_low", "wind_speed_10m", "wind_speed_80m", "wind_speed_120m", "wind_speed_180m", "wind_direction_10m", "wind_direction_80m", "wind_direction_120m", "wind_direction_180m", "wind_gusts_10m", "temperature_80m", "temperature_120m", "temperature_180m"],
			"models": "ecmwf_ifs",
			"timezone": "GMT",
		}
		responses = openmeteo.weather_api(url, params = params)

		# Process first location. Add a for-loop for multiple locations or weather models
		response = responses[0]

		# Process hourly data. The order of variables needs to be the same as requested.
		hourly = response.Hourly()
		hourly_temperature_2m = hourly.Variables(0).ValuesAsNumpy()
		hourly_cloud_cover = hourly.Variables(1).ValuesAsNumpy()
		hourly_cloud_cover_low = hourly.Variables(2).ValuesAsNumpy()
		hourly_wind_speed_10m = hourly.Variables(3).ValuesAsNumpy()
		hourly_wind_speed_80m = hourly.Variables(4).ValuesAsNumpy()
		hourly_wind_speed_120m = hourly.Variables(5).ValuesAsNumpy()
		hourly_wind_speed_180m = hourly.Variables(6).ValuesAsNumpy()
		hourly_wind_direction_10m = hourly.Variables(7).ValuesAsNumpy()
		hourly_wind_direction_80m = hourly.Variables(8).ValuesAsNumpy()
		hourly_wind_direction_120m = hourly.Variables(9).ValuesAsNumpy()
		hourly_wind_direction_180m = hourly.Variables(10).ValuesAsNumpy()
		hourly_wind_gusts_10m = hourly.Variables(11).ValuesAsNumpy()
		hourly_temperature_80m = hourly.Variables(12).ValuesAsNumpy()
		hourly_temperature_120m = hourly.Variables(13).ValuesAsNumpy()
		hourly_temperature_180m = hourly.Variables(14).ValuesAsNumpy()

		hourly_data = {
			"date": pd.date_range(
				start = pd.to_datetime(hourly.Time(), unit = "s", utc = True),
				end =  pd.to_datetime(hourly.TimeEnd(), unit = "s", utc = True),
				freq = pd.Timedelta(seconds = hourly.Interval()),
				inclusive = "left"
			)
		}

		hourly_data["temperature_2m"] = hourly_temperature_2m
		hourly_data["cloud_cover"] = hourly_cloud_cover
		hourly_data["cloud_cover_low"] = hourly_cloud_cover_low
		hourly_data["wind_speed_10m"] = hourly_wind_speed_10m
		hourly_data["wind_speed_80m"] = hourly_wind_speed_80m
		hourly_data["wind_speed_120m"] = hourly_wind_speed_120m
		hourly_data["wind_speed_180m"] = hourly_wind_speed_180m
		hourly_data["wind_direction_10m"] = hourly_wind_direction_10m
		hourly_data["wind_direction_80m"] = hourly_wind_direction_80m
		hourly_data["wind_direction_120m"] = hourly_wind_direction_120m
		hourly_data["wind_direction_180m"] = hourly_wind_direction_180m
		hourly_data["wind_gusts_10m"] = hourly_wind_gusts_10m
		hourly_data["temperature_80m"] = hourly_temperature_80m
		hourly_data["temperature_120m"] = hourly_temperature_120m
		hourly_data["temperature_180m"] = hourly_temperature_180m

		hourly_dataframe = pd.DataFrame(data = hourly_data)

		# Process daily data. The order of variables needs to be the same as requested.
		daily = response.Daily()
		daily_sunrise = daily.Variables(0).ValuesInt64AsNumpy()
		daily_sunset = daily.Variables(1).ValuesInt64AsNumpy()
		daily_sunshine_duration = daily.Variables(2).ValuesAsNumpy()
		daily_shortwave_radiation_sum = daily.Variables(3).ValuesAsNumpy()

		daily_data = {
			"date": pd.date_range(
				start = pd.to_datetime(daily.Time(), unit = "s", utc = True),
				end =  pd.to_datetime(daily.TimeEnd(), unit = "s", utc = True),
				freq = pd.Timedelta(seconds = daily.Interval()),
				inclusive = "left"
			)
		}

		daily_data["sunrise"] = daily_sunrise
		daily_data["sunset"] = daily_sunset
		daily_data["sunshine_duration"] = daily_sunshine_duration
		daily_data["shortwave_radiation_sum"] = daily_shortwave_radiation_sum

		daily_dataframe = pd.DataFrame(data = daily_data)


		hourly_dataframe["UTC_timestamp"] = pd.Timestamp.now(tz="UTC").timestamp()
		daily_dataframe["UTC_timestamp"] = pd.Timestamp.now(tz="UTC").timestamp()

		hourly_dataframe["location"] = "Blachownia"
		daily_dataframe["location"] = "Blachownia"

		daily_dataframe

		daily_json = daily_dataframe.to_json(
			path_or_buf=None, 
			orient='records',
			lines=True,
			date_format='iso',
			force_ascii=False
			)

		hourly_json = hourly_dataframe.to_json(
			path_or_buf=None, 
			orient='records',
			lines=True,
			date_format='iso',
			force_ascii=False
			)

		file_name = "Blachownia_" + datetime.now().strftime("raw_data_%Y-%m-%d_%H:%M")
		folder_path_daily = "meteo/raw_data/daily/" + datetime.now().strftime("%Y-%m-%d")
		folder_path_hourly = "meteo/raw_data/hourly/" + datetime.now().strftime("%Y-%m-%d")

		full_path_daily = f"{folder_path_daily}/{file_name}"
		full_path_hourly = f"{folder_path_hourly}/{file_name}"

		bucket = storage_client.bucket(BUCKET_NAME)

		blob = bucket.blob(full_path_hourly)

		blob.upload_from_string(
			data=hourly_json,
			content_type="application/json"
		)

		blob = bucket.blob(full_path_daily)

		blob.upload_from_string(
			data=daily_json,
			content_type="application/json"
		)

		return {
			"status": "success",
			"bucket": BUCKET_NAME,
			"file_path": [full_path_daily, full_path_hourly]
		}, 200

	except Exception as e:
		{
			"status" : "failed",
			"error" : e
		}, 500

